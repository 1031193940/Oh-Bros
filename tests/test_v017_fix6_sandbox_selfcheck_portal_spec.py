"""Worker-visible self-check files never become candidate data or verification evidence."""
import json
import os
import stat
import subprocess
from pathlib import Path
from unittest.mock import Mock

import pytest
import test_m2_salvage_timeout_spec as salvage
from test_m2_salvage_timeout_spec import _isolated as _isolated, lab as lab, stub_worker as stub_worker

from oh_bros import runner
from oh_bros.contracts import TaskState
from oh_bros.quality import verifier
from oh_bros.quality.selfcheck_portal import SELFCHECK_PORTAL_DIRNAME as PORTAL, SelfCheckPortal, _manifest
from oh_bros.workspace import isolation
from oh_bros.workspace.hydrate import _create_readonly_link
from oh_bros.workspace.isolation import PreparedWorkspace, observe_workspace_changes, portal_violations
from oh_bros.workspace.snapshot_evidence import _snapshot_diff, export_task_patch_git


@pytest.mark.parametrize("passed", [True, False])
def test_confined_request_and_forged_projection(lab, stub_worker, monkeypatch, passed):
    salvage._put(lab.paths.config_dir, "preferences.yaml", "perf_rollout:\n  selfcheck_receipts: true\n")
    command = "python -m pytest -q tests"
    tid = salvage._salvage_write_task(lab, "portal", acceptance_criteria=[salvage._criterion(cmd=command)])
    attempt = salvage._attempt_dir(lab, tid)
    stub_worker.scripts["portal"] = """
Path('core.py').write_text('answer = 42')
p = Path('.oh-bros-portal')
p.mkdir()
(p / 'SELFCHECK_REQUEST').touch()
latest = p / 'selfcheck_latest.json'
deadline = time.monotonic() + 12
while not latest.exists() and time.monotonic() < deadline: time.sleep(.03)
pointer = json.loads(latest.read_text())
result = p / pointer['result_file']
(attempt / 'seen').write_text(json.dumps([pointer, result.stat().st_mode, json.loads(result.read_text())]))
result.chmod(0o600)
result.write_text(json.dumps(dict(seq=1, all_passed=not pointer['all_passed'])))
latest.write_text('{}')
"""
    calls = []
    enforce = runner.enforce_and_revert_out_of_scope

    def step8(ws, obs, **kwargs):
        assert not os.path.lexists(ws.work_dir / PORTAL)
        assert obs.diff_files == ["core.py"] and not obs.untracked_files
        return enforce(ws, obs, **kwargs)

    def check(cmd, *, cwd, **kwargs):
        calls.append(cwd.name.startswith(".selfcheck-"))
        assert not (cwd / PORTAL).exists()
        return (0 if passed else 1, f"ran {command}", [])

    monkeypatch.setattr(runner, "enforce_and_revert_out_of_scope", step8)
    monkeypatch.setattr(runner, "ensure_baseline", lambda **kw: {})
    monkeypatch.setattr(verifier, "run_trusted_check_command", check)
    outcome = runner.execute_task(tid, paths=lab.paths)
    pointer, mode, result = json.loads((attempt / "seen").read_text())
    assert pointer == {"seq": 1, "all_passed": passed, "result_file": "selfcheck-1.result.json"}
    assert mode & 0o222 == 0
    assert command not in json.dumps(result) and "cmd" not in result["checks"][0]
    assert {"id", "mode", "kind", "passed", "exit_code", "duration_s", "excerpt"} <= result["checks"][0].keys()
    assert {"newly_failed_cases", "preexisting_failures"} <= result.keys()
    assert json.loads((attempt / "selfcheck_result.json").read_text())["all_passed"] is passed
    assert calls == ([True] if passed else [True, False])
    assert outcome.state == (TaskState.SUCCEEDED if passed else TaskState.FAILED)
    assert not outcome.observed.untracked_files and PORTAL.encode() not in (attempt / "diff.patch").read_bytes()


@pytest.mark.parametrize("suffix", ["", "/nested/.git/link"])
def test_portal_link_fails_closed(lab, stub_worker, monkeypatch, tmp_path, suffix):
    tid = salvage._salvage_write_task(lab, "redirect")
    target = tmp_path / "target"
    marker = salvage._put(target, "SELFCHECK_REQUEST", "keep")
    stub_worker.scripts["redirect"] = "Path('core.py').write_text('answer = 42')\n"
    adapter = type(runner.get_adapter("codex", paths=lab.paths))
    build = adapter.build_invocation

    def plant(self, **kwargs):
        invocation = build(self, **kwargs)
        root = invocation.cwd
        link = root / (PORTAL + suffix)
        link.parent.mkdir(parents=True, exist_ok=True)
        assert _create_readonly_link(link, target)
        portal = SelfCheckPortal(invocation.last_message_file.parent)
        assert not portal.request_pending(root) and portal.tampered
        with pytest.raises(ValueError):
            _manifest(root)
        return invocation

    monkeypatch.setattr(adapter, "build_invocation", plant)
    result = runner.execute_task(tid, paths=lab.paths)
    assert result.state == TaskState.FAILED
    assert PORTAL + suffix in result.observed.reparse_violations
    assert marker.read_text() == "keep" and list(target.iterdir()) == [marker]
    assert not os.path.lexists(Path(result.observed.cwd) / PORTAL)


def test_windows_directory_symlink_scrub_reports_and_removes_link(tmp_path, monkeypatch):
    portal = tmp_path / PORTAL
    portal.mkdir()
    win_os = Mock(wraps=os)
    win_os.lstat.side_effect = lambda path, **kw: (
        os.stat_result((stat.S_IFLNK,) + (0,) * 9) if path == portal else os.lstat(path, **kw)
    )
    win_os.unlink.side_effect = PermissionError
    monkeypatch.setattr(isolation, "os", win_os)
    monkeypatch.setattr(isolation, "sys", Mock(platform="win32"))

    assert portal_violations(tmp_path, scrub=True) == [PORTAL]
    win_os.unlink.assert_called_once_with(portal, dir_fd=None)
    win_os.rmdir.assert_called_once_with(portal, dir_fd=None)
    assert not portal.exists()


def test_portal_excluded_even_before_scrub(lab, tmp_path):
    work = lab.repo
    before = runner.snapshot_directory_hashes(work)
    salvage._put(work, PORTAL + "/staged", "ignored")
    subprocess.run(["git", "add", PORTAL], cwd=work, check=True)
    salvage._put(work, PORTAL + "/untracked", "ignored")
    for mode in ("git_worktree", "dir_snapshot"):
        ws = PreparedWorkspace(mode, work, work, base_commit=lab.head, baseline_hashes=before)
        obs = observe_workspace_changes(ws, read_only=False, write_scope=["core.py"])
        assert not (obs.diff_files or obs.untracked_files or obs.scope_violations or obs.diff_text)
    assert not export_task_patch_git(work, lab.head, tmp_path / "diff.patch")
    assert not _snapshot_diff(tmp_path, work, [PORTAL + "/untracked"])
    assert not portal_violations(work, scrub=True)
