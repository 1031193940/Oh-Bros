"""Contracts for Windows PowerShell transcript cleanup and security guards."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

import test_m1_win_sandbox_failfast_spec as fallback
import test_p2a_write_fresh_reuse_and_carry_spec as takeover
from oh_bros import mcp_server, native_verify, runner
from oh_bros.contracts import TaskState
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import integrator
from oh_bros.workspace import ps_transcript as ps
from oh_bros.workspace.hydrate import HydrationResult
from oh_bros.workspace.isolation import PreparedWorkspace

lab, worker = takeover.lab, takeover.worker
RUN = "r-ps-transcript"
FILENAME = "PowerShell_transcript.HOST.ABCDEF.20240101120000.txt"
FILENAME2 = "PowerShell_transcript.HOST.GHIJKL.20240101120001.txt"
REPORT = "## Status\ndone\n\n## Summary\nFixed add()."
LOG = f"PS_Logs/20240101/{FILENAME}"
SECOND_LOG = f"PS_Logs/20240101/{FILENAME2}"
BAD_NAME = LOG.replace("ABCDEF", "ABC")
DEFAULT_POLICY = ps.WindowsPowerShellTranscriptPolicy(True, (("PS_Logs",),))
WINDOWS_KEY = r"Software\Policies\Microsoft\Windows\PowerShell\Transcription"
CORE_KEY = r"Software\Policies\Microsoft\PowerShellCore\Transcription"
SEPARATOR = b"**********************"
PS5 = b"\r\n".join((
    b"\xef\xbb\xbf" + SEPARATOR, b"Windows PowerShell transcript start", b"Start time: 20240101120000",
    b"Username: TEST\\user", b"RunAs User: TEST\\user", b"Configuration Name: ", b"Machine: HOST",
    b"Host Application: powershell.exe", b"Process ID: 4321", b"PSVersion: 5.1.19041.1", SEPARATOR,
    b"Transcript started, output file is user.", b"",
))
PS7 = PS5.replace(b"Windows PowerShell", b"PowerShell").replace(b"5.1.19041.1", b"7.4.0")
PS7_LF = PS7.removeprefix(b"\xef\xbb\xbf").replace(b"\r\n", b"\n")
NO_TAIL = PS5.split(b"Process ID:")[0]
cleanup = ps.cleanup_windows_powershell_transcripts


@pytest.fixture
def registry(monkeypatch):
    fake = Mock(KEY_READ=0x20019, KEY_WOW64_64KEY=0x100, KEY_WOW64_32KEY=0x200,
                HKEY_LOCAL_MACHINE=0x80000002, HKEY_CURRENT_USER=0x80000001)
    fake.entries = {}
    fake.OpenKey.side_effect = lambda hive, key, reserved, access: fake.entries[hive, key]
    fake.QueryValueEx.side_effect = lambda values, name: (values[name], 1)
    monkeypatch.setattr(ps, "IS_WINDOWS", True)
    monkeypatch.setattr(ps, "winreg", fake)
    return fake


def test_policy_reads_only_enabled_registry_keys_and_normalizes_dirs(registry):
    machine, user = registry.HKEY_LOCAL_MACHINE, registry.HKEY_CURRENT_USER
    registry.entries = {
        (machine, WINDOWS_KEY): {"EnableTranscripting": 0, "OutputDirectory": "IgnoredLogs"},
        (machine, CORE_KEY): {"EnableTranscripting": 1, "OutputDirectory": r"C:\Users\me\Documents"},
        (user, WINDOWS_KEY): {"EnableTranscripting": 1, "OutputDirectory": ""},
        (user, CORE_KEY): {"EnableTranscripting": 1, "OutputDirectory": r"Custom\Logs"},
    }
    policy = ps.get_windows_powershell_transcript_policy()
    assert policy.enabled is True and len(policy.relative_output_dirs) == 2
    assert set(policy.relative_output_dirs) == {(), ("Custom", "Logs")}
    assert {call.args for call in registry.OpenKey.call_args_list} == {
        (hive, key, 0, registry.KEY_READ | view) for hive, key in registry.entries
        for view in (registry.KEY_WOW64_64KEY, registry.KEY_WOW64_32KEY)
    }
    assert registry.CloseKey.call_count == 8


def test_policy_skips_unsafe_output_dirs_and_non_windows(registry, monkeypatch):
    for value in (r"C:\Temp\Logs", r"\\server\share", r"\absolute", "../escape", "PS_Logs/../../escape",
                  ".git/PS_Logs", "node_modules/PS_Logs", ".venv/PS_Logs", ".oh-bros-cargo-target/PS_Logs",
                  "PS_Logs:stream"):
        registry.entries[registry.HKEY_LOCAL_MACHINE, WINDOWS_KEY] = {"EnableTranscripting": 1, "OutputDirectory": value}
        assert ps.get_windows_powershell_transcript_policy() == ps.WindowsPowerShellTranscriptPolicy(), value
    registry.OpenKey.reset_mock()
    monkeypatch.setattr(ps, "IS_WINDOWS", False)
    assert not ps.get_windows_powershell_transcript_policy().enabled
    registry.OpenKey.assert_not_called()


def test_missing_output_directory_is_distinct_from_access_denied(registry):
    registry.entries[registry.HKEY_LOCAL_MACHINE, WINDOWS_KEY] = {"EnableTranscripting": 1}
    assert ps.get_windows_powershell_transcript_policy().relative_output_dirs == ((),)
    registry.QueryValueEx.side_effect = [(1, 4), PermissionError()] * 2
    assert not ps.get_windows_powershell_transcript_policy().enabled


@pytest.mark.parametrize(("raw", "expected"), [
    (r".\PS_Logs", (("PS_Logs",),)), (".", ((),)), (r"PS_Logs\sub", (("PS_Logs", "sub"),)),
    (r"%USERPROFILE%\PS_Logs", ()), (r"%OH_BROS_UNSET_PS_VAR%\PS_Logs", ()), ("../PS_Logs", ()),
    (r".\.git\PS_Logs", ()),
])
def test_policy_normalizes_dot_paths_and_expands_or_rejects_env_vars(tmp_path, monkeypatch, registry, raw, expected):
    monkeypatch.setenv("USERPROFILE", str(tmp_path / "profile"))
    monkeypatch.delenv("OH_BROS_UNSET_PS_VAR", raising=False)
    registry.entries[registry.HKEY_LOCAL_MACHINE, WINDOWS_KEY] = {"EnableTranscripting": 1, "OutputDirectory": raw}
    assert ps.get_windows_powershell_transcript_policy() == ps.WindowsPowerShellTranscriptPolicy(bool(expected), expected)


def test_transcript_relative_path_and_filename_validation():
    matches = ps.is_windows_powershell_transcript_rel
    for rel in (LOG, f"PS_Logs/{FILENAME2}", f"Frontend/ps_logs/20240101/{FILENAME}", LOG.replace("/", "\\")):
        assert matches(rel, DEFAULT_POLICY), rel
    for rel in (FILENAME, f"Other/{FILENAME}", f"PS_Logs/extra/20240101/{FILENAME}", f"PS_Logs/2024010/{FILENAME}",
                f"node_modules/{LOG}", f".git/{LOG}", f"PS_Logs/20240101/evil:{FILENAME}", f"../{LOG}",
                BAD_NAME, LOG.replace(".HOST", "..HOST")):
        assert not matches(rel, DEFAULT_POLICY), rel
    assert not matches(LOG, ps.WindowsPowerShellTranscriptPolicy(False, DEFAULT_POLICY.relative_output_dirs))
    custom = ps.WindowsPowerShellTranscriptPolicy(True, (("Custom", "Logs"),))
    assert matches(f"custom/logs/20240101/{FILENAME}", custom)
    assert matches(f"frontend/CUSTOM/logs/{FILENAME}", custom)
    empty = ps.WindowsPowerShellTranscriptPolicy(True, ((),))
    for prefix in ("", "20240101/", "frontend/20240101/"):
        assert matches(prefix + FILENAME, empty)
    assert not matches(f"frontend/{FILENAME}", empty)
    assert not matches(f"202401/{FILENAME}", empty)
    assert not matches(FILENAME, ps.WindowsPowerShellTranscriptPolicy(enabled=True))
    for prefix in (" fixtures", " .venv", " .git", " ", "PS_Logs .", "nested/dot.", "nested/space ", "nested/\tname"):
        assert not matches(f"{prefix}/{LOG}", DEFAULT_POLICY), prefix
    assert not matches(LOG + " ", DEFAULT_POLICY)


def test_header_validation_accepts_real_forms_and_rejects_spoof_or_padding():
    valid = ps.is_windows_powershell_transcript_header
    assert valid(PS5) and valid(PS7_LF)
    for raw in (b"", NO_TAIL, PS5 + b"\x00", PS5.replace(b"Username:", b"User:"),
                PS5.replace(b"Start time:", b"Start:"), PS5.replace(b"Windows PowerShell", b"Bash"),
                PS5.replace(b"Process ID: 4321\r\n", b""), PS5.replace(b"PSVersion: 5.1.19041.1\r\n", b""),
                PS5.replace(b"\r\n" + SEPARATOR, b"")):
        assert not valid(raw), raw
    assert not valid(NO_TAIL + b"filler\n" * 12000, truncated=True)
    assert not valid(NO_TAIL.rstrip(), truncated=True)
    assert valid(NO_TAIL.rstrip() + b"x" * 70000 + b"\r\n", truncated=True)


@pytest.fixture(autouse=True)
def isolated_environment(tmp_path, monkeypatch):
    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR", "GIT_CONFIG_COUNT"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    for key, name in (("DATA_DIR", "data"), ("CONFIG_DIR", "config"), ("CACHE_DIR", "cache"),
                      ("WORKTREE_ROOT", "wt")):
        monkeypatch.setenv(f"OH_BROS_{key}", str(tmp_path / name))
    for key in ("OH_BROS_DEPTH", "OH_BROS_ALLOW_WORKTREE_HOST", "OH_BROS_HOST_MODEL"):
        monkeypatch.delenv(key, raising=False)


def _git(repo: Path, *args: str) -> str:
    done = subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, text=True,
                          encoding="utf-8", errors="replace")
    return done.stdout.strip()


@pytest.fixture
def repo(tmp_path, windows_policy):
    repo = tmp_path / "repo"
    repo.mkdir(parents=True, exist_ok=True)
    for args in (("init",), ("config", "user.name", "Test User"), ("config", "user.email", "test@local"),
                 ("config", "core.autocrlf", "false")):
        _git(repo, *args)
    (repo / "src").mkdir(exist_ok=True)
    (repo / "tests").mkdir(exist_ok=True)
    (repo / "src" / "math_mod.py").write_text("def add(a, b):\n    return a - b  # bug\n", encoding="utf-8")
    (repo / "src" / "other.py").write_text("VAL = 1\n", encoding="utf-8")
    (repo / "check_ok.py").write_text("raise SystemExit(0)\n", encoding="utf-8")
    (repo / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "init")
    return repo


@pytest.fixture
def windows_policy(monkeypatch):
    monkeypatch.setattr(ps, "IS_WINDOWS", True)
    if sys.platform != "win32":
        monkeypatch.setattr(ps, "_win32_final_path_for_fd", lambda fd: os.readlink(f"/proc/self/fd/{fd}"))
    policy = Mock(return_value=DEFAULT_POLICY)
    monkeypatch.setattr(ps, "get_windows_powershell_transcript_policy", policy)
    return policy


@pytest.fixture
def snapshot(tmp_path, windows_policy):
    project = tmp_path / "project"
    project.mkdir()
    return PreparedWorkspace("dir_snapshot", tmp_path / "work", project)


def _worktree(repo):
    head = _git(repo, "rev-parse", "HEAD")
    work = repo.parent / "work"
    _git(repo, "worktree", "add", "--detach", str(work), head)
    return PreparedWorkspace("git_worktree", work, repo, base_commit=head)


def _put(path: Path, data: bytes = PS5) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def test_cleanup_git_worktree_handles_ps5_ps7_custom_empty_and_subdir(repo, windows_policy):
    windows_policy.return_value = ps.WindowsPowerShellTranscriptPolicy(True, (("PS_Logs",), ("Custom", "Logs"), ()))
    workspace = _worktree(repo)
    work = workspace.work_dir
    logs = {LOG: PS5, f"PS_Logs/{FILENAME2}": PS7_LF, f"Custom/Logs/20240101/{FILENAME}": PS7,
            FILENAME: PS5, f"20240101/{FILENAME2}": PS5, f"frontend/{SECOND_LOG}": PS7}
    for rel, data in logs.items():
        _put(work / rel, data)
    assert set(cleanup(workspace)) == set(logs)
    assert all(not (work / rel).exists() for rel in (*logs, "PS_Logs", "Custom/Logs"))
    assert (work / "src/math_mod.py").read_text(encoding="utf-8").startswith("def add")
    assert work.is_dir() and (work / ".git").exists()


def test_cleanup_dir_snapshot_removes_new_logs_but_preserves_baseline_files(snapshot, tmp_path):
    baseline = snapshot.baseline_dir = tmp_path / "baseline"
    snapshot.baseline_hashes = {LOG: "deadbeef", f"frontend/{LOG}".lower(): "hash"}
    _put(baseline / LOG)
    _put(baseline / "ps_logs/20240102" / FILENAME2, b"baseline")
    kept = [_put(snapshot.work_dir / rel) for rel in (LOG, f"frontend/{LOG}", f"PS_LOGS/20240102/{FILENAME2}")]
    new = _put(snapshot.work_dir / SECOND_LOG, PS7)
    assert cleanup(snapshot) == [SECOND_LOG]
    assert not new.exists() and all(path.exists() for path in kept)


def test_unavailable_snapshot_baseline_preserves_candidate(snapshot, tmp_path):
    snapshot.baseline_dir = tmp_path / "missing"
    target = _put(snapshot.work_dir / LOG)
    assert cleanup(snapshot) == [] and target.exists()
    detect = ps.is_reparse_or_symlink

    def deny_baseline(path):
        if path == snapshot.baseline_dir:
            raise PermissionError
        return detect(path)

    with patch.object(ps, "is_reparse_or_symlink", deny_baseline):
        assert cleanup(snapshot) == [] and target.exists()


def test_cleanup_rejects_forged_content_wrong_names_dirs_and_gates(snapshot, windows_policy, monkeypatch, tmp_path):
    work, project = snapshot.work_dir, snapshot.project_root
    files = {LOG: NO_TAIL, SECOND_LOG: PS5 + b"\x00", BAD_NAME: PS5, f"Other/20240101/{FILENAME}": PS5,
             f"node_modules/{LOG}": PS5, f".git/{LOG}": PS5}
    for rel, data in files.items():
        _put(work / rel, data)
    assert cleanup(snapshot) == []
    assert all((work / rel).exists() for rel in files)

    valid = _put(work / LOG)
    windows_policy.return_value = ps.WindowsPowerShellTranscriptPolicy(False, DEFAULT_POLICY.relative_output_dirs)
    assert cleanup(snapshot) == []
    windows_policy.return_value = DEFAULT_POLICY
    assert cleanup(PreparedWorkspace("direct", work, project)) == []
    assert cleanup(PreparedWorkspace("dir_snapshot", work, project, readonly_manifest=tmp_path / "manifest")) == []
    assert cleanup(PreparedWorkspace("dir_snapshot", work, tmp_path)) == []
    monkeypatch.setattr(ps, "IS_WINDOWS", False)
    assert cleanup(snapshot) == []
    assert valid.exists()


def test_cleanup_rejects_tracked_and_staged_files(repo):
    _put(repo / LOG)
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "tracked transcript")
    workspace = _worktree(repo)
    work = workspace.work_dir
    assert (work / LOG).exists()
    assert cleanup(workspace) == [] and (work / LOG).exists()
    staged = _put(work / SECOND_LOG, PS7)
    _git(work, "add", SECOND_LOG)
    assert cleanup(workspace) == [] and staged.exists()
    # A staged deletion plus a recreated untracked file must still be protected by the base tree.
    _git(work, "rm", "--cached", LOG)
    assert cleanup(workspace) == [] and (work / LOG).exists()


def test_cleanup_rejects_frozen_protected_and_excluded_paths(snapshot):
    target = _put(snapshot.work_dir / LOG)
    for options in (dict(frozen_paths=["PS_Logs/**"]), dict(protected_paths=[FILENAME]),
                    dict(frozen_paths=["/PS_Logs/**"]), dict(protected_paths=[r"\PS_Logs\**"]),
                    dict(exclude_paths=[LOG]), dict(exclude_paths=["PS_Logs/**"]), dict(exclude_paths=["/PS_Logs/**"])):
        assert cleanup(snapshot, **options) == [] and target.exists(), options
    literal = LOG.replace("HOST", "HOST[a]")
    kept = _put(snapshot.work_dir / literal)
    assert cleanup(snapshot, frozen_paths=["", "   ", "/"], protected_paths=["./"],
                   exclude_paths=["/", f" /.//./{literal.lower()}/// "]) == [LOG]
    assert not target.exists() and kept.exists()


def test_cleanup_requires_known_mode_and_skips_unreadable_entries(snapshot, monkeypatch):
    target = _put(snapshot.work_dir / LOG)
    assert cleanup(PreparedWorkspace("unknown", snapshot.work_dir, snapshot.project_root)) == []
    blocked = _put(snapshot.work_dir / SECOND_LOG)
    detect = ps.is_reparse_or_symlink

    def deny_one(path):
        if path == blocked:
            raise PermissionError
        return detect(path)

    monkeypatch.setattr(ps, "is_reparse_or_symlink", deny_one)
    assert cleanup(snapshot) == [LOG] and not target.exists() and blocked.exists()


def test_cleanup_rejects_rewritten_paths_before_reading(snapshot):
    target = _put(snapshot.work_dir / LOG)
    with patch.object(ps.os, "open", side_effect=AssertionError("unsafe path opened")):
        assert not ps._try_cleanup_candidate(snapshot.work_dir, " /" + LOG)
        with patch.object(ps, "resolve_inside", return_value=target):
            assert not ps._try_cleanup_candidate(snapshot.work_dir, SECOND_LOG)
    with patch.object(ps, "_win32_final_path_for_fd", return_value=str(snapshot.work_dir / SECOND_LOG)):
        with patch.object(ps.os, "read") as read:
            assert cleanup(snapshot) == [] and target.exists()
            read.assert_not_called()


def test_cleanup_rejects_symlink_and_junction(snapshot, tmp_path, monkeypatch, request):
    outside = tmp_path / "outside"
    target = _put(outside / "20240101" / FILENAME)
    snapshot.work_dir.mkdir()
    link = snapshot.work_dir / "PS_Logs"
    if os.name == "nt":
        import _winapi
        _winapi.CreateJunction(str(outside), str(link))
        request.addfinalizer(link.rmdir)
    else:
        link.symlink_to(outside, target_is_directory=True)
        request.addfinalizer(link.unlink)
    assert cleanup(snapshot) == [] and target.exists()
    leaf = _put(snapshot.work_dir / "frontend" / LOG)
    detect = ps.is_reparse_or_symlink
    monkeypatch.setattr(ps, "is_reparse_or_symlink", lambda path: path == leaf or detect(path))
    assert cleanup(snapshot) == [] and leaf.exists()


def test_cleanup_unlink_permission_failure_fails_closed(snapshot):
    target = _put(snapshot.work_dir / LOG)
    with patch.object(ps.os, "unlink", side_effect=PermissionError()) as unlink, patch.object(ps.time, "sleep"):
        assert cleanup(snapshot) == [] and target.exists()
        assert unlink.call_count == 4


def test_cleanup_rechecks_file_identity_before_retry(snapshot):
    target = _put(snapshot.work_dir / LOG)
    replacement = _put(snapshot.work_dir / "replacement", b"real edit")
    with patch.object(ps.os, "unlink", side_effect=[PermissionError(), None]) as unlink:
        with patch.object(ps.time, "sleep", side_effect=lambda seconds: replacement.replace(target)):
            assert cleanup(snapshot) == []
    assert unlink.call_count == 1 and target.read_bytes() == b"real edit"


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 directory sharing semantics")
def test_cleanup_pins_parents_through_retry_and_releases_only_current_dir(snapshot, monkeypatch):
    work = snapshot.work_dir
    target = _put(work / LOG)
    remove = Path.rmdir
    checked = []

    def assert_pinned(directory):
        with pytest.raises(PermissionError):
            directory.rename(directory.with_name("moved"))
        checked.append(directory)

    def prune(directory):
        assert_pinned(directory.parent)
        remove(directory)

    unlink = os.unlink
    with patch.object(ps.os, "unlink", side_effect=PermissionError) as attempt:
        def retry(_):
            for parent in (work, target.parent.parent, target.parent):
                assert_pinned(parent)
            attempt.side_effect = unlink

        monkeypatch.setattr(ps.time, "sleep", retry)
        monkeypatch.setattr(Path, "rmdir", prune)
        assert cleanup(snapshot) == [LOG]
    assert checked == [work, target.parent.parent, target.parent, target.parent.parent, work]
    assert not target.parent.parent.exists()
    work.rename(work.with_name("released"))


@pytest.mark.parametrize("during_retry", [True, False])
def test_cleanup_rechecks_ancestor_reparse_before_retry_and_pruning(snapshot, during_retry):
    target = _put(snapshot.work_dir / LOG)
    detect, unlink = ps.is_reparse_or_symlink, os.unlink
    with patch.object(ps.os, "unlink", side_effect=[PermissionError(), None] if during_retry else unlink) as attempt:
        def reparse(path):
            return (attempt.called and path == target.parent.parent) or detect(path)

        with patch.object(ps, "is_reparse_or_symlink", reparse), patch.object(ps.time, "sleep"):
            assert cleanup(snapshot) == ([] if during_retry else [LOG])
        assert attempt.call_count == 1 and target.parent.is_dir()


def _add_mock_agent(tmp_path: Path, script: Path, agent_id: str, family: str) -> None:
    cfg = tmp_path / "config"
    cfg.mkdir(parents=True, exist_ok=True)
    custom = cfg / "custom_agents.yaml"
    existing = custom.read_text(encoding="utf-8") if custom.exists() else "agents:\n"

    def esc(path: Path) -> str:
        return str(path).replace("\\", "\\\\")

    custom.write_text(
        existing + f"  {agent_id}:\n    display_name: {agent_id}\n    vendor: {family}\n"
        f"    family: {family}\n    command: \"{esc(sys.executable)}\"\n"
        f"    args: [\"{esc(script)}\"]\n    capabilities: [code_read, code_write]\n", encoding="utf-8")


def _prepare_write(repo, scope, agent="native:self", **options):
    prep = json.loads(mcp_server.oh_bros_prepare(
        run_id=RUN, request_id="write-ps", project_root=str(repo), goal="Fix add in isolated worktree",
        risk="low", access="write", agent=agent, write_scope=scope, **options,
    ))
    assert prep["ok"] is True, prep
    return prep


def _assert_clean_patch(path):
    patch_text = path.read_text(encoding="utf-8")
    assert "return a + b" in patch_text
    assert "PowerShell_transcript" not in patch_text and "PS_Logs" not in patch_text


def test_runner_cleanup_before_takeover(lab, worker, tmp_path, monkeypatch, windows_policy):
    task_id, work = takeover._resume_writer(lab, tmp_path, monkeypatch, checkpoint_digest=True)
    transcript = _put(work / LOG)
    result = runner.execute_task(task_id, paths=lab.paths)
    assert result.state == TaskState.SUCCEEDED and result.observed.context.workspace_reused
    assert worker.turns and not transcript.exists()


def test_runner_cleanup_before_codex_fallback(tmp_path, monkeypatch, windows_policy):
    fallback._configure_windows_codex(tmp_path, monkeypatch)
    paths = fallback._paths(tmp_path, monkeypatch)
    _, _, task_id = fallback._prepare_runner_task(paths, tmp_path / "project", monkeypatch)
    calls = []

    def spawn(argv, *, cwd, **kwargs):
        calls.append(argv)
        if len(calls) == 1:
            _put(Path(cwd) / LOG)
            return fallback._ExitedWorker(fallback._codex_events([(fallback._SPAWN_FAILURE, 1)] * 3))
        assert not (Path(cwd) / LOG).exists()
        return fallback._ExitedWorker(fallback._codex_events([("ok", 0)]))

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    result = runner.execute_task(task_id, paths=paths)
    assert result.state == TaskState.SUCCEEDED and len(calls) == 2


@pytest.mark.parametrize("revert_ignore", [False, True])
def test_runner_cleanup_excludes_transcript_from_wide_scope_diff(repo, tmp_path, revert_ignore):
    worker = tmp_path / "ps_worker.py"
    worker.write_text(
        "import pathlib\n"
        "root = pathlib.Path.cwd()\n"
        f"if {revert_ignore}: (root / '.gitignore').write_text('PS_Logs/\\n')\n"
        "(root / 'src' / 'math_mod.py').write_text("
        "'def add(a, b):\\n    return a + b\\n', encoding='utf-8')\n"
        f"p = root / 'PS_Logs' / '20240101' / {FILENAME!r}\n"
        "p.parent.mkdir(parents=True, exist_ok=True)\n"
        f"p.write_bytes({PS5!r})\n"
        f"print({REPORT!r})\n",
        encoding="utf-8",
    )
    _add_mock_agent(tmp_path, worker, "mock-ps", "fam_ps")

    scope = ["src/**", "PS_Logs/**"] if revert_ignore else ["**"]
    prep = _prepare_write(repo, scope, "mock-ps", safety_override_reason="wide scope transcript regression")
    result = runner.execute_task(prep["task_id"])

    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    obs = result.observed
    assert obs.scope_violations == obs.reverted_violations == ([".gitignore"] if revert_ignore else [])
    assert not [p for p in obs.untracked_files if "PowerShell_transcript" in p]
    if not revert_ignore:
        assert "T1" not in obs.matched_ratchet_triggers
        assert obs.risk_effective in ("low", "medium")
    assert obs.diff_artifact_ref is not None
    _assert_clean_patch(Path(obs.diff_artifact_ref))
    worktree = Path(obs.cwd)
    assert not (worktree / "PS_Logs").exists()
    assert not any(worktree.rglob("PowerShell_transcript*"))


def test_native_verify_and_release_gate_cleanup_and_integration_review(repo, tmp_path):
    prep = _prepare_write(repo, ["src/**"])
    task_id = prep["task_id"]
    worktree = Path(prep["worktree_path"])
    (worktree / "src" / "math_mod.py").write_text("def add(a, b):\n    return a + b\n", encoding="utf-8")
    transcript = _put(worktree / LOG)

    submitted = json.loads(mcp_server.oh_bros_report_submit(
        run_id=RUN, task_id=task_id, raw_report=REPORT,
        files_touched=["src/math_mod.py"], duration_s=0.1, succeeded=True,
        lease_token=prep["lease_token"],
    ))
    assert submitted["ok"] is True and submitted["state"] == TaskState.SUCCEEDED.value, submitted
    ledger = Ledger(resolve_paths().db_path)
    obs = json.loads(ledger.get_task(task_id)["result_json"])["observed"]
    assert obs["scope_violations"] == []
    assert obs["reverted_violations"] == []
    assert obs["revert_failures"] == []
    assert "T1" not in obs["matched_ratchet_triggers"]
    assert obs["risk_effective"] in ("low", "medium")
    run_dir = resolve_paths().runs_dir / RUN
    _assert_clean_patch(run_dir / "tasks" / task_id / "a1/diff.patch")
    assert not transcript.exists()

    task_row = ledger.get_task(task_id)
    accepted = json.loads(mcp_server.oh_bros_decide(
        RUN, task_id, int(task_row["revision"]), "accept"))
    assert accepted["ok"] is True and accepted["state"] == TaskState.ACCEPTED.value, accepted
    assert accepted["integration"]["merged"] == [task_id]

    run_row = ledger.get_run(RUN)
    assert run_row is not None
    evidence = integrator.collect_release_gate_evidence(run_row, run_dir, ledger)
    assert not [f for f in evidence["active_failures"] if f.startswith(
        ("scope_violations:", "reparse_violations:", "test_tampering_detected:"))]
    int_wt_str = run_row.get("integration_worktree")
    if int_wt_str:
        int_wt = Path(int_wt_str)
        assert not any(int_wt.rglob("PowerShell_transcript*"))

    reviewer = tmp_path / "reviewer.py"
    reviewer.write_text(f"print({REPORT!r})\n", encoding="utf-8")
    _add_mock_agent(tmp_path, reviewer, "mock-rev", "revfam_ps")
    review_prep = json.loads(mcp_server.oh_bros_prepare(
        run_id=RUN, request_id="integration-review", project_root=str(repo),
        goal="Review integration diff", role="verify_review", risk="medium",
        access="read_only", review_target="integration", agent="mock-rev",
    ))
    assert review_prep["ok"] is True, review_prep
    pack_path = review_prep.get("blind_review_pack")
    assert pack_path and Path(pack_path).is_file()
    assert "PowerShell_transcript" not in Path(pack_path).read_text(encoding="utf-8")


@pytest.fixture
def hydrate_log(monkeypatch):
    def hydrate(*, work_dir, **kwargs):
        _put(work_dir / SECOND_LOG)
        return HydrationResult(steps_run=["custom:hydrate"])

    monkeypatch.setattr(native_verify, "hydrate_workspace", hydrate)


def test_native_verify_preserves_legacy_hydrated_log_and_cleans_after_revert(repo, hydrate_log, windows_policy):
    windows_policy.return_value = ps.WindowsPowerShellTranscriptPolicy()
    # Only .gitignore is out of scope. The re-exposed log would otherwise enter the patch.
    prep = _prepare_write(repo, ["src/**", LOG])
    windows_policy.return_value = DEFAULT_POLICY
    work = Path(prep["worktree_path"])
    _put(work / "src/math_mod.py", b"def add(a, b):\n    return a + b\n")
    _put(work / ".gitignore", FILENAME.encode())
    exposed = _put(work / LOG)
    submitted = json.loads(mcp_server.oh_bros_report_submit(
        run_id=RUN, task_id=prep["task_id"], raw_report=REPORT, files_touched=["src/math_mod.py"],
        duration_s=0.1, succeeded=True, lease_token=prep["lease_token"],
    ))
    row = Ledger(resolve_paths().db_path).get_task(prep["task_id"])
    obs = json.loads(row["result_json"])["observed"]
    assert submitted["ok"] and submitted["state"] == TaskState.SUCCEEDED.value, submitted
    assert obs["reverted_violations"] == [".gitignore"]
    assert not obs["untracked_files"] and not exposed.exists()
    assert (work / SECOND_LOG).read_bytes() == PS5 and not obs["revert_failures"]
    _assert_clean_patch(Path(obs["diff_artifact_ref"]))


def test_native_git_refresh_cleanup_prevents_dirty_conflict(repo, hydrate_log):
    original_branch = _git(repo, "rev-parse", "--abbrev-ref", "HEAD")
    prep = _prepare_write(repo, ["src/math_mod.py"])
    task_id = prep["task_id"]
    worktree = Path(prep["worktree_path"])
    transcript = _put(worktree / LOG)
    meta = resolve_paths().runs_dir / RUN / "tasks" / task_id / "native_workspace.json"
    hints = json.loads(meta.read_text(encoding="utf-8"))
    assert SECOND_LOG not in hints["hydrated_file_hashes"] and not (worktree / SECOND_LOG).exists()
    legacy = f"legacy/{LOG}"
    _put(worktree / legacy)
    hints["hydrated_file_hashes"][legacy] = hashlib.sha256(PS5).hexdigest()
    meta.write_text(json.dumps(hints), encoding="utf-8")

    _git(repo, "checkout", "-b", "ps-integration")
    (repo / "src" / "other.py").write_text("VAL = 2\n", encoding="utf-8")
    _git(repo, "add", "src/other.py")
    _git(repo, "commit", "-m", "advance integration")
    _git(repo, "checkout", original_branch)
    ledger = Ledger(resolve_paths().db_path)
    ledger.set_run_integration_info(RUN, branch="ps-integration")

    status, detail = native_verify.refresh_native_worktree_from_integration(
        RUN, task_id, ledger, resolve_paths())

    assert status == "refreshed", detail
    assert not transcript.exists()
    assert not (worktree / SECOND_LOG).exists()
    assert SECOND_LOG not in json.loads(meta.read_text(encoding="utf-8"))["hydrated_file_hashes"]
    assert (worktree / "src" / "other.py").read_text(encoding="utf-8") == "VAL = 2\n"


def test_native_snapshot_refresh_distinguishes_real_edits_from_transcripts(tmp_path, windows_policy, monkeypatch, hydrate_log):
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    project = tmp_path / "project"
    _put(project / "app.txt", b"before")
    _put(project / "old" / LOG)
    prep = _prepare_write(project, ["app.txt"])
    work = Path(prep["worktree_path"])
    assert (work / "old" / LOG).exists() and not (work / SECOND_LOG).exists()
    baseline = work.with_name(work.name + ".baseline")
    assert (baseline / "old" / LOG).exists() and not (baseline / SECOND_LOG).exists()
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    integration = paths.runs_dir / RUN / "integration/snapshot"
    _put(integration / "app.txt", b"after")
    _put(integration / "new" / LOG)
    ledger.set_run_integration_info(RUN, worktree=str(integration))

    candidate = _put(work / LOG, b"real edit")
    status, detail = native_verify.refresh_native_worktree_from_integration(RUN, prep["task_id"], ledger, paths)
    assert status == "dirty_conflict", detail
    assert candidate.read_bytes() == b"real edit"
    candidate.write_bytes(PS5)
    status, detail = native_verify.refresh_native_worktree_from_integration(RUN, prep["task_id"], ledger, paths)
    assert status == "refreshed", detail
    assert not candidate.exists() and (work / "app.txt").read_bytes() == b"after"
    assert (work / "new" / LOG).exists() and not (work / SECOND_LOG).exists()
    assert (baseline / "new" / LOG).exists() and not (baseline / SECOND_LOG).exists()
