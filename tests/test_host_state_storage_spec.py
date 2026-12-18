"""Stage 0 host recovery and offline policy contracts."""

from __future__ import annotations

import hashlib
import json
import os
import stat
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from oh_bros.adapters import registry
from oh_bros.adapters.base import AdapterCapabilities, is_offline_network_policy
from oh_bros.contracts import HostStateSnapshot, TaskBrief
from oh_bros.storage.host_state import (
    HOST_STATE_FILENAME,
    MAX_HOST_STATE_BYTES,
    format_host_state_anchor,
    host_state_rel_ref,
    inspect_host_state,
    load_host_state_readonly,
    save_host_state,
)


def test_snapshot_defaults_and_summary() -> None:
    state = HostStateSnapshot(run_id="r")
    assert (state.schema_version, state.version, state.round, state.max_rounds) == ("v1", 1, 0, 2)
    assert (state.status, state.source_policy, state.payload) == ("active", "offline", {})
    assert state.updated_at
    assert HostStateSnapshot(run_id="r", summary="\t a \r\n b   ").summary == "a b"
    summary = HostStateSnapshot(run_id="r", summary="界" * 167).summary
    assert summary == "界" * 166
    assert len(HostStateSnapshot(run_id="r", summary="a" * 501).summary) == 500


@pytest.mark.parametrize(("field", "value"), [
    ("version", True), ("version", 0), ("round", False), ("round", True), ("round", -1),
    ("max_rounds", True), ("max_rounds", 0), ("max_rounds", 11), ("extra", 1),
    ("schema_version", "v2"), ("source_policy", "unknown"), ("status", "done"),
])
def test_invalid_snapshot_fields(field: str, value: object) -> None:
    with pytest.raises(ValidationError, match=field):
        HostStateSnapshot.model_validate({"run_id": "r", field: value})


def test_round_cap() -> None:
    assert HostStateSnapshot(run_id="r", round=10, max_rounds=10).round == 10
    with pytest.raises(ValidationError, match="round_cap_exceeded: round 3 exceeds max_rounds 2"):
        HostStateSnapshot(run_id="r", round=3)


def test_task_brief_legacy_defaults_and_invalid_stage() -> None:
    brief = TaskBrief(goal="inspect")
    assert brief.stage_round is None and brief.network_policy is None
    assert not is_offline_network_policy(brief)
    for value in (True, False, 0, -1):
        with pytest.raises(ValidationError, match="stage_round"):
            TaskBrief(goal="inspect", stage_round=value)
    with pytest.raises(ValidationError, match="network_policy"):
        TaskBrief(goal="inspect", network_policy="other")


@pytest.mark.parametrize(("policy", "offline"), [("offline", True), ("scoped", True), ("web", False)])
def test_offline_policy(policy: str, offline: bool) -> None:
    brief = TaskBrief.model_validate({"goal": "inspect", "network_policy": policy, "stage_round": 1})
    assert brief.stage_round == 1
    assert is_offline_network_policy(brief) is offline


def test_only_explicit_offline_declarations_count(monkeypatch: pytest.MonkeyPatch) -> None:
    supports = registry.agent_adapter_supports_read_only_offline
    defaults = AdapterCapabilities(direct_read_only=True, resume=True)
    monkeypatch.setattr(registry.CodexAdapter, "capabilities", defaults)
    assert not supports("codex")
    caps = replace(defaults, read_only_offline_enforced=True)
    monkeypatch.setattr(registry.CodexAdapter, "capabilities", caps)
    assert registry.adapter_declares_read_only_offline("codex")
    assert supports("codex") and supports("alias", "codex")
    for key in ("", " ", "unknown", "generic_cli", "native:self"):
        assert not registry.adapter_declares_read_only_offline(key)
        assert not supports(key)
        assert not supports("codex", key)
    assert not supports("native:self", "codex")
    assert not supports(" native:self", "codex")
    assert not supports("", "codex")
    monkeypatch.setattr(registry.CodexAdapter, "capabilities", SimpleNamespace(read_only_offline_enforced=True))
    assert not supports("codex")


def test_missing_read_is_side_effect_free(tmp_path: Path) -> None:
    run = tmp_path / "missing"
    assert inspect_host_state(run) == (None, None)
    assert load_host_state_readonly(run) is None
    assert not run.exists()
    assert inspect_host_state(tmp_path) == (None, None)


def test_deterministic_round_trip_and_anchor(tmp_path: Path) -> None:
    run = tmp_path / "runs" / "r"
    state = HostStateSnapshot(
        run_id="r", skill="  bros-\nreview ", version=2, round=1, status="pivoted", source_policy="scoped",
        payload={"z": "隐私", "a": 1}, summary="private summary", direction="private direction",
    )
    path, digest = save_host_state(run, state)
    assert path == run / "host_state.json"
    expected = json.dumps(state.model_dump(), ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    assert path.read_bytes() == expected.encode("utf-8")
    assert digest == hashlib.sha256(path.read_bytes()).hexdigest()
    assert inspect_host_state(run) == (state, None)
    assert load_host_state_readonly(run) == state
    assert save_host_state(run, state) == (path, digest)
    assert format_host_state_anchor(state) == (
        "ref=r/host_state.json skill=bros- review v=2 round=1/2 status=pivoted policy=scoped"
    )


def test_failed_atomic_replace_preserves_previous_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    state = HostStateSnapshot(run_id="r")
    path, _ = save_host_state(tmp_path, state)

    def fail_replace(source: Path, target: Path) -> None:
        assert source.parent == path.parent and source != path and target == path
        raise OSError("interrupted")

    monkeypatch.setattr(Path, "replace", fail_replace)
    with pytest.raises(OSError, match="interrupted"):
        save_host_state(tmp_path, state.model_copy(update={"version": 2}))
    assert load_host_state_readonly(tmp_path) == state
    assert not list(tmp_path.glob("host_state.json.*.tmp"))


def test_progress_and_cap_are_monotonic(tmp_path: Path) -> None:
    state = HostStateSnapshot(run_id="r", version=2, round=1, max_rounds=3)
    save_host_state(tmp_path, state)
    for field, bad in (("run_id", "other"), ("version", 1), ("round", 0), ("max_rounds", 4)):
        with pytest.raises(ValueError, match=field):
            save_host_state(tmp_path, state.model_copy(update={field: bad}))
        assert load_host_state_readonly(tmp_path) == state
    progress = state.model_copy(update={"version": 3, "round": 2, "max_rounds": 2})
    save_host_state(tmp_path, progress)
    assert load_host_state_readonly(tmp_path) == progress


def test_save_revalidates_before_writing(tmp_path: Path) -> None:
    state = HostStateSnapshot(run_id="r")
    with pytest.raises(ValueError, match="round_cap_exceeded"):
        save_host_state(tmp_path, state.model_copy(update={"round": 3}))
    with pytest.raises(ValueError, match="run_id"):
        save_host_state(tmp_path, HostStateSnapshot(run_id="../bad"))
    with pytest.raises(ValueError, match="run_id"):
        host_state_rel_ref("../bad")
    for number in (float("nan"), float("inf"), -float("inf")):
        with pytest.raises(ValueError):
            save_host_state(tmp_path, HostStateSnapshot(run_id="r", payload={"n": number}))
    assert not (tmp_path / HOST_STATE_FILENAME).exists()


def test_utf8_size_limit_includes_final_newline(tmp_path: Path) -> None:
    assert MAX_HOST_STATE_BYTES == 256 * 1024
    state = HostStateSnapshot(run_id="r", payload={"text": "界"})
    path, _ = save_host_state(tmp_path, state)
    state.payload["text"] += "x" * (MAX_HOST_STATE_BYTES - path.stat().st_size)
    save_host_state(tmp_path, state)
    assert path.stat().st_size == MAX_HOST_STATE_BYTES
    assert load_host_state_readonly(tmp_path) == state
    state.payload["text"] += "x"
    with pytest.raises(ValueError):
        save_host_state(tmp_path, state)
    assert path.stat().st_size == MAX_HOST_STATE_BYTES
    path.write_bytes(path.read_bytes() + b" ")
    assert inspect_host_state(tmp_path)[1]
    with pytest.raises(ValueError):
        load_host_state_readonly(tmp_path)


@pytest.mark.parametrize("raw", [
    b"\xff", b"{", b"[]", b'{"run_id":"../bad"}', b'{"run_id":"r","version":false}',
    b'{"run_id":"r","payload":{"n":NaN}}', b'{"run_id":"r","payload":{"n":Infinity}}',
    b'{"run_id":"r","payload":{"n":-Infinity}}', b"[" * 2000 + b"]" * 2000,
])
def test_invalid_state_is_reported_and_never_overwritten(tmp_path: Path, raw: bytes) -> None:
    path = tmp_path / HOST_STATE_FILENAME
    path.write_bytes(raw)
    state, err = inspect_host_state(tmp_path)
    assert state is None and err and len(err) < 100
    with pytest.raises(ValueError) as exc:
        load_host_state_readonly(tmp_path)
    assert str(exc.value) == err
    with pytest.raises(ValueError):
        save_host_state(tmp_path, HostStateSnapshot(run_id="r"))
    assert path.read_bytes() == raw


def _assert_unsafe(run: Path) -> None:
    state, err = inspect_host_state(run)
    assert state is None and err
    with pytest.raises(ValueError):
        load_host_state_readonly(run)
    with pytest.raises(OSError):
        save_host_state(run, HostStateSnapshot(run_id="r"))


def test_non_regular_paths(tmp_path: Path) -> None:
    (tmp_path / HOST_STATE_FILENAME).mkdir()
    _assert_unsafe(tmp_path)
    file = tmp_path / "file"
    file.touch()
    _assert_unsafe(file)


@pytest.mark.parametrize("directory", [True, False])
@pytest.mark.parametrize("symlink", [True, False])
@pytest.mark.parametrize("dangling", [True, False])
def test_link_attributes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, directory: bool, symlink: bool, dangling: bool,
) -> None:
    run = tmp_path / "r"
    if not dangling:
        save_host_state(run, HostStateSnapshot(run_id="r"))
    elif not directory:
        run.mkdir()
    unsafe = run if directory else run / HOST_STATE_FILENAME
    lstat = Path.lstat

    def reparse(p: Path) -> object:
        if p == unsafe:
            if symlink:
                return SimpleNamespace(st_mode=stat.S_IFLNK)
            mode = stat.S_IFDIR if directory else stat.S_IFREG
            return SimpleNamespace(st_mode=mode, st_file_attributes=stat.FILE_ATTRIBUTE_REPARSE_POINT)
        return lstat(p)

    monkeypatch.setattr(Path, "lstat", reparse)
    _assert_unsafe(run)


@pytest.mark.skipif(os.name != "nt", reason="Windows directory junctions")
@pytest.mark.parametrize("directory", [True, False])
def test_live_and_dangling_junctions(tmp_path: Path, directory: bool) -> None:
    import _winapi

    dest = tmp_path / "dest"
    dest.mkdir()
    link = tmp_path / ("link" if directory else HOST_STATE_FILENAME)
    try:
        _winapi.CreateJunction(str(dest), str(link))
    except PermissionError as exc:
        pytest.skip(f"junction creation denied: {exc}")
    run = link if directory else tmp_path
    _assert_unsafe(run)
    dest.rmdir()
    _assert_unsafe(run)
    assert not dest.exists()


@pytest.mark.parametrize("directory", [True, False])
def test_dangling_and_live_links(tmp_path: Path, directory: bool) -> None:
    link = tmp_path / ("link" if directory else HOST_STATE_FILENAME)
    dest = tmp_path / "dest"
    try:
        link.symlink_to(dest, target_is_directory=directory)
    except OSError as exc:
        if not isinstance(exc, PermissionError) and getattr(exc, "winerror", None) != 1314:
            raise
        pytest.skip(f"symlinks unavailable: {exc}")
    run = link if directory else tmp_path
    _assert_unsafe(run)
    assert not dest.exists()
    if directory:
        dest.mkdir()
    else:
        dest.write_bytes(b'{"run_id":"r"}')
    _assert_unsafe(run)
    assert link.is_symlink()
