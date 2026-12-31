"""PostToolUse reads may advance turn metadata, but must never count as edits."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from test_explicit_optin_hooks_spec import _git, _init_repo, _state
from test_p0_review_coverage_spec import RUN, _native_review_task

from oh_bros import hooks_cmd as hooks
from oh_bros.paths import ensure_dirs, resolve_paths

SESSION = {"conversationId": "conv-a"}
CORE_FILES = ("src/app.py", "config.yaml", "settings.json")
EMPTY_EDITS = {
    "core_files": [],
    "edit_workspaces": [],
    "seen_dirty_fingerprints": {},
    "last_edit_at": None,
    "edit_seq": 0,
    "stop_review_blocks": 0,
    "stop_review_blocks_total": 0,
    "reminded_stop_review": False,
    "reminded_delegate": False,
}


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "repo-a"
    _init_repo(root, dict.fromkeys(CORE_FILES, "original\n"))
    return root


def _turn(root: Path, prompt: str = "/bros-arena inspect") -> dict:
    return {**SESSION, "workspaceRoot": str(root), "lastUserInput": prompt}


def _post(payload: dict, target: str, name: str = "read_file") -> None:
    assert hooks.handle_post_tool({**payload, "toolCall": {"name": name, "args": {"Path": target}}}) == {}


def _edit_fields() -> dict:
    state = _state(resolve_paths())
    return {key: state[key] for key in EMPTY_EDITS}


@pytest.mark.parametrize("name", hooks.READ_TOOL_NAMES)
@pytest.mark.parametrize("key", ["Path", "path", "TargetFile", "FilePath", "AbsolutePath"])
def test_read_has_no_edit_context(tmp_path, name, key):
    payload = {**_turn(tmp_path), "toolCall": {"name": name, "args": {key: "src/app.py"}}}
    assert hooks._edit_context(payload) == (hooks._normalize_root(str(tmp_path)), None)


@pytest.mark.parametrize(
    "command", ["/bros-arena", "/bros-how", "/bros-why", "/bros-interrogate", "/bros-forge", "/bros-crucible"]
)
def test_explicit_reads_never_trigger_delegation_or_review(repo, command):
    payload = _turn(repo, command)
    assert hooks.handle_pre_invocation(payload) == {}
    assert _state(resolve_paths())["explicit_oh_bros"] is True
    for target in CORE_FILES:
        _post(payload, target)
    assert _edit_fields() == EMPTY_EDITS
    assert hooks.handle_pre_invocation(payload) == {}
    assert hooks.handle_stop(payload) == {"decision": "allow"}


@pytest.mark.parametrize("listed", [True, False])
def test_cross_workspace_reads_keep_active_root(repo, tmp_path, listed):
    other = tmp_path / "repo-b"
    targets = ("AGENTS.md", "skills/bros-arena/SKILL.md", "src/other.py")
    _init_repo(other, dict.fromkeys(targets, "other\n"))
    payload = _turn(repo)
    payload["workspacePaths"] = [str(repo), str(other)] if listed else [str(repo)]
    assert hooks.handle_pre_invocation(payload) == {}
    for target in targets:
        _post(payload, str(other / target))
        assert _state(resolve_paths())["workspace_root"] == hooks._normalize_root(str(repo))
    assert _edit_fields() == EMPTY_EDITS
    assert hooks.handle_pre_invocation(payload) == {}
    assert hooks.handle_stop(payload) == {"decision": "allow"}


@pytest.mark.parametrize("name", ["read_file", "Read", "view_file"])
def test_normal_reads_preserve_original_dirty_snapshot(repo, name):
    payload = _turn(repo, "explain this code")
    target = repo / "src/app.py"
    target.write_text("preexisting\n", encoding="utf-8")
    assert hooks.handle_session_start(payload) == {}
    before = _state(resolve_paths())
    assert before["dirty_snapshotted"] and before["preexisting_dirty"]
    target.write_text("external change\n", encoding="utf-8")
    _post(payload, "src/app.py", name)
    after = _state(resolve_paths())
    assert after["preexisting_dirty"] == before["preexisting_dirty"]
    assert after["dirty_snapshotted"] is True
    assert _edit_fields() == EMPTY_EDITS


@pytest.mark.parametrize("name", hooks.READ_TOOL_NAMES)
def test_unstarted_normal_read_skips_edit_processing_and_session_creation(tmp_path, monkeypatch, name):
    def unexpected(*args):
        pytest.fail("read entered edit processing")

    monkeypatch.setattr(hooks, "_edit_context", unexpected)
    monkeypatch.setattr(hooks, "_content_fingerprint", unexpected)
    _post(_turn(tmp_path, "explain this code"), "src/app.py", name)
    assert not list((resolve_paths().data_dir / "hook_sessions").glob("*.json"))


def _edit_two_files(repo: Path) -> None:
    for target in CORE_FILES[:2]:
        (repo / target).write_text("changed\n", encoding="utf-8")
        _post(_turn(repo), target, "edit_file")


def test_read_after_block_preserves_review_counters_and_fingerprints(repo):
    _edit_two_files(repo)
    assert hooks.handle_stop(_turn(repo))["decision"] == "continue"
    before = _edit_fields()
    assert before["stop_review_blocks"] == 1 and before["reminded_stop_review"] is True
    assert before["edit_seq"] == 2 and before["seen_dirty_fingerprints"]
    _post({**_turn(repo), "stepIdx": 8}, "settings.json")
    assert _state(resolve_paths())["max_step_idx"] == 8
    assert _edit_fields() == before


@pytest.mark.parametrize("existing", [False, True])
def test_explicit_read_binds_workspace_for_textless_dirty_stop(repo, existing):
    if existing:
        assert hooks.handle_session_start(SESSION) == {}
        assert not _state(resolve_paths()).get("workspace_root")
    else:
        assert not (resolve_paths().data_dir / "hook_sessions" / "conv-a.json").exists()
    _post(_turn(repo), "settings.json")
    state = _state(resolve_paths())
    assert state["explicit_oh_bros"] is True
    assert state["workspace_root"] == hooks._normalize_root(str(repo))
    assert _edit_fields() == EMPTY_EDITS
    for target in CORE_FILES[:2]:
        (repo / target).write_text("external change\n", encoding="utf-8")
    assert hooks.handle_stop(SESSION)["decision"] == "continue"


def test_textless_read_can_supply_missing_root_once(repo, tmp_path):
    assert hooks.handle_session_start(SESSION) == {}
    _post({**SESSION, "cwd": str(repo)}, "src/app.py")
    _post({**SESSION, "cwd": str(tmp_path)}, "src/app.py")
    assert _state(resolve_paths())["workspace_root"] == hooks._normalize_root(str(repo))
    assert _edit_fields() == EMPTY_EDITS


@pytest.mark.parametrize("rootless", [True, False])
def test_stale_read_cannot_bind_or_replace_workspace(repo, tmp_path, rootless):
    payload = {**_turn(repo), "stepIdx": 9, "invocationNum": 5}
    if rootless:
        del payload["workspaceRoot"]
    assert hooks.handle_pre_invocation(payload) == {}
    before = _state(resolve_paths())
    _post({**_turn(tmp_path), "stepIdx": 4, "invocationNum": 2}, "src/app.py")
    assert _state(resolve_paths()) == before


def test_textless_read_advances_completed_counters_without_reopening(repo):
    payload = {**_turn(repo), "stepIdx": 2, "invocationNum": 1}
    assert hooks.handle_pre_invocation(payload) == {}
    assert hooks.handle_stop(payload) == {"decision": "allow"}
    before = _state(resolve_paths())
    assert before["turn_completed"] is True
    _post({**SESSION, "stepIdx": 4, "invocationNum": 3}, "src/app.py")
    after = _state(resolve_paths())
    assert after["turn_completed"] is True and after["turn_seq"] == before["turn_seq"]
    assert after["max_step_idx"] == 4 and after["max_invocation_num"] == 3
    assert _edit_fields() == EMPTY_EDITS


@pytest.mark.parametrize("name", ["read_file", "Read", "view_file"])
def test_native_receipt_and_model_survive_read_isolation(tmp_path, name):
    paths = resolve_paths()
    ensure_dirs(paths)
    task_id = _native_review_task(tmp_path)
    _post({**_turn(tmp_path), "modelName": "test-model"}, "src/app.py", name)
    receipt = paths.runs_dir / RUN / "tasks" / task_id / "a1" / hooks.HOST_READ_FILES_NAME
    recorded = json.loads(receipt.read_text(encoding="utf-8"))
    assert recorded["tool"] == name
    assert Path(recorded["path"]) == tmp_path / "src/app.py"
    assert json.loads((paths.data_dir / "host_model.json").read_text(encoding="utf-8"))["modelName"] == "test-model"
    assert _edit_fields() == EMPTY_EDITS


@pytest.mark.parametrize("active", [True, False])
def test_failed_or_inapplicable_receipt_never_falls_through_to_edits(tmp_path, monkeypatch, active):
    paths = resolve_paths()
    ensure_dirs(paths)
    if active:
        _native_review_task(tmp_path)
    original_open = Path.open
    attempts = []

    def fail_receipt(path, *args, **kwargs):
        if path.name == hooks.HOST_READ_FILES_NAME:
            attempts.append(path)
            raise OSError("receipt unavailable")
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", fail_receipt)
    _post(_turn(tmp_path), "src/app.py")
    assert bool(attempts) is active
    assert _edit_fields() == EMPTY_EDITS


@pytest.mark.parametrize("tool", [
    *({"name": name} for name in hooks.WRITE_TOOL_NAMES),
    {}, {"name": None}, {"name": 7}, {"name": []}, {"name": {}},
    {"name": "READ_FILE"}, {"name": "read"}, {"name": "get_file_content"},
])
def test_writes_and_unrecognized_names_still_track_core_paths(tmp_path, tool):
    call = {**tool, "args": {"Path": "src/app.py"}}
    assert hooks.handle_post_tool({**_turn(tmp_path), "toolCall": call}) == {}
    edits = _edit_fields()
    assert edits["edit_seq"] == 1
    assert list(map(Path, edits["core_files"])) == [tmp_path / "src/app.py"]


def test_missing_name_and_null_args_are_safe(tmp_path):
    assert hooks.handle_post_tool({**_turn(tmp_path), "toolCall": {"args": None}}) == {}
    assert _edit_fields() == EMPTY_EDITS


def test_read_after_git_restore_cannot_hide_prior_edits(repo):
    _edit_two_files(repo)
    _git(repo, "restore", "--", *CORE_FILES[:2])
    _post(_turn(repo), "src/app.py")
    assert _edit_fields()["edit_seq"] == 2
    assert hooks.handle_stop(_turn(repo))["decision"] == "continue"
