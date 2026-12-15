"""P0 cold-start workspace/baseline fast-paths: behavior + security invariants."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from oh_bros.contracts import AcceptanceCriterion, TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.quality import baseline, verifier
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import context_pack, hydrate, isolation, scope_guard, worktree_pool
from oh_bros.workspace.project_contract import ProjectContract


def put(path: Path, data: bytes | str = b"x") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data.encode("utf-8") if isinstance(data, str) else data)
    return path


def ac(cid: str, check: str = "pytest -q", mode: str | None = "must_pass") -> AcceptanceCriterion:
    return AcceptanceCriterion(id=cid, text=cid, check=check, mode=mode)  # type: ignore[arg-type]


# ── P0-1: baseline helpers ─────────────────────────────────────────────────


def test_baseline_filter_splits_prespawn_and_cache_only_modes() -> None:
    must_pass = ac("must", mode="must_pass")
    expect_red = ac("red", mode="expect_red")
    red_to_green = ac("r2g", mode="red_to_green")
    no_regression = ac("noreg", mode="no_regression")
    legacy = ac("legacy", mode=None)

    prespawn, cache_only = baseline.filter_prespawn_baseline_checks(
        [must_pass, red_to_green, expect_red, no_regression, legacy]
    )

    assert prespawn == [red_to_green, no_regression, legacy]
    assert cache_only == [must_pass, expect_red]


def test_baseline_cache_key_dedupes_identical_commands_across_ids() -> None:
    contract = ProjectContract()
    first = ac("first")
    second = ac("second", check="  pytest -q  ")

    assert baseline.baseline_cache_key(first, contract) == baseline.baseline_cache_key(second, contract)
    assert baseline.baseline_cache_key(first, contract).startswith("cmd@")
    assert baseline.baseline_cache_key(first, contract) == baseline.baseline_cache_key(first, contract)
    assert baseline.baseline_cache_key(first, contract) != baseline.baseline_cache_key(
        ac("first", check="pytest tests/other.py"), contract
    )
    assert baseline.baseline_cache_key(first, contract) != baseline.baseline_cache_key(
        ac("first", mode="no_regression"), contract
    )


def test_baseline_cache_only_reads_ledger_without_commands_or_git(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "repo"
    root.mkdir()
    contract = ProjectContract()
    criterion = ac("cached", check="never-run")
    db = Ledger(resolve_paths().db_path)
    repo_hash = hashlib.sha256(str(root.resolve()).encode("utf-8")).hexdigest()[:12]
    check_key = baseline.baseline_cache_key(
        criterion,
        contract,
        project_root=root,
        effective_env=baseline.effective_allowlist_env(root, contract.verification.env_allowlist),
    )
    db.save_baseline(
        repo_hash=repo_hash,
        base_commit="deadbeef",
        check_id=check_key,
        exit_code=0,
        failed_cases=["tests/test_old.py::test_known"],
        excerpt="known preexisting failure",
    )

    def boom(*args: object, **kwargs: object) -> object:
        raise AssertionError("cache-only lookup must not spawn work")

    monkeypatch.setattr(baseline, "baseline_identity", boom)
    monkeypatch.setattr(baseline, "run_trusted_check_command", boom)
    result = baseline.ensure_baseline(
        ledger=db,
        project_root=root,
        base_commit="deadbeef",
        baseline_cwd=root,
        checks=[],
        cache_only_checks=[criterion],
        contract=contract,
    )
    assert result == {
        "cached": {
            "exit_code": 0,
            "failed_cases": ["tests/test_old.py::test_known"],
            "excerpt": "known preexisting failure",
            "cache_hit": True,
        }
    }

    missing = ac("missing", check="also-never-run")
    assert baseline.ensure_baseline(
        ledger=db,
        project_root=root,
        base_commit="deadbeef",
        baseline_cwd=root,
        checks=[],
        cache_only_checks=[missing],
        contract=contract,
    ) == {}


# ── P0-5: hydrate fast-paths ───────────────────────────────────────────────


def _fake_python_workspace(tmp_path: Path) -> Path:
    work = tmp_path / "work"
    put(work / "uv.lock", "lock-v1")
    put(work / "pyproject.toml", "[project]\nname='fixture'\n")
    put(work / ".git" / "HEAD", "a" * 40 + "\n")
    (work / ".venv").mkdir(parents=True, exist_ok=True)
    put(work / ".venv/pyvenv.cfg", "version = 3.12.1\n")
    bindir = hydrate.worktree_venv_bin(work)
    bindir.mkdir(parents=True, exist_ok=True)
    py = put(bindir / ("python.exe" if hydrate.IS_WINDOWS else "python"), b"")
    if os.name != "nt":
        py.chmod(0o755)
    (work / ".venv/site-packages").mkdir(parents=True, exist_ok=True)
    return work


def test_hydrate_stamp_caches_editable_and_env_walk_and_warm_hit_skips_both(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = _fake_python_workspace(tmp_path)
    cfg = ProjectContract()
    verify_calls: list[Path] = []
    collect_calls: list[Path] = []

    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)

    def sync(argv: list[str], *, cwd: Path, **kwargs: object) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(hydrate, "_run_cmd", sync)

    def verify(work_dir: Path, package_name: str | None = None, *, project_root: Path | None = None) -> tuple[bool, str]:
        verify_calls.append(work_dir)
        return True, "ok"

    real_collect = hydrate._collect_env_reparse_info

    def collect(
        work_dir: Path, env_dirs: tuple[str, ...] = hydrate._HYDRATED_ENV_DIRS,
    ) -> tuple[dict[str, str], dict[str, dict[str, object]]]:
        if env_dirs == hydrate._HYDRATED_ENV_DIRS:
            collect_calls.append(work_dir)
        return real_collect(work_dir, env_dirs=env_dirs)

    monkeypatch.setattr(hydrate, "verify_python_editable_root", verify)
    monkeypatch.setattr(hydrate, "_collect_env_reparse_info", collect)

    args = dict(work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False, contract=cfg)
    cold = hydrate.hydrate_workspace(**args)
    assert cold.ok
    assert cold.editable_probe_ran is True  # the spawned probe really ran on a cold hydrate
    assert verify_calls == [work] and len(collect_calls) == 1
    stamp = json.loads((work / ".venv/.oh-bros-hydrate.stamp").read_text(encoding="utf-8"))
    assert stamp["editable_root_verified"] is True
    # The worker-writable stamp stays compact; full link metadata lives only in Hub trust.
    assert set(stamp).isdisjoint({"allowed_reparse", "allowed_reparse_targets", "allowed_reparse_target_identities"})
    trust = json.loads(hydrate._hydrate_trust_path(work).read_text(encoding="utf-8"))
    assert trust["editable_root_verified"] is True
    assert trust["allowed_reparse_targets"] == {}
    assert trust["allowed_reparse_target_identities"] == {}

    warm = hydrate.hydrate_workspace(**args)
    assert warm.ok
    assert warm.steps_run == ["uv_sync:warm_hit", "python:editable_root_verified"]
    assert verify_calls == [work]  # the 204ms probe subprocess was skipped
    assert warm.editable_probe_ran is False  # a warm trust-cache hit must never claim a probe ran
    assert len(collect_calls) == 1  # the redundant full env walk was skipped on the warm hit


def test_hydrate_warm_hit_recollects_env_links_when_another_env_dir_exists(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = _fake_python_workspace(tmp_path)
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)
    monkeypatch.setattr(hydrate, "_run_cmd", lambda argv, *, cwd, **kw: subprocess.CompletedProcess(argv, 0, "", ""))
    monkeypatch.setattr(hydrate, "verify_python_editable_root", lambda *a, **kw: (True, "ok"))
    args = dict(work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False,
                contract=ProjectContract())
    assert hydrate.hydrate_workspace(**args).ok

    # `node_modules` is outside the `.venv` stamp digest: cached link metadata must not be trusted.
    outside, inside = tmp_path / "outside", work / "inside-target"
    outside.mkdir()
    inside.mkdir()
    node_modules = work / "node_modules"
    node_modules.mkdir()
    _directory_link(node_modules / "borrowed", outside)
    _directory_link(node_modules / "own", inside)
    warm = hydrate.hydrate_workspace(**args)
    assert warm.ok and warm.steps_run[0] == "uv_sync:warm_hit"
    assert "node_modules/borrowed" not in warm.allowed_reparse_targets  # external link unauthorized
    assert "node_modules/own" in warm.allowed_reparse_targets


def test_hydrate_custom_commands_never_cache_pre_command_editable_verification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = _fake_python_workspace(tmp_path)
    cfg = ProjectContract.model_validate({"hydration": {"mode": "auto", "custom_commands": ["echo mutate"]}})
    verify_calls: list[Path] = []
    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)
    monkeypatch.setattr(hydrate, "_run_cmd", lambda argv, *, cwd, **kw: subprocess.CompletedProcess(argv, 0, "", ""))
    monkeypatch.setattr(hydrate, "verify_python_editable_root",
                        lambda w, *a, **kw: (verify_calls.append(w), (True, "ok"))[1])
    args = dict(work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False, contract=cfg)

    assert hydrate.hydrate_workspace(**args).ok
    stamp = json.loads((work / ".venv/.oh-bros-hydrate.stamp").read_text(encoding="utf-8"))
    assert stamp["editable_root_verified"] is False and verify_calls == [work]
    assert hydrate.hydrate_workspace(**args).ok
    assert verify_calls == [work, work]  # the pre-command verdict was not reused



def test_hydrate_node_steps_clear_pre_node_editable_root_verification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = _fake_python_workspace(tmp_path)
    put(work / "package-lock.json", "{}")
    cfg = ProjectContract.model_validate(
        {"hydration": {"mode": "auto", "node": {"strategy": "npm_ci"}}}
    )
    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    monkeypatch.setattr(
        hydrate.shutil, "which",
        lambda name: "fixture-uv" if name == "uv" else ("fixture-npm" if name == "npm" else None),
    )
    monkeypatch.setattr(
        hydrate, "_run_cmd", lambda argv, *, cwd, **kw: subprocess.CompletedProcess(argv, 0, "", "")
    )
    monkeypatch.setattr(hydrate, "verify_python_editable_root", lambda *a, **kw: (True, "ok"))

    result = hydrate.hydrate_workspace(
        work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False, contract=cfg,
    )

    assert result.ok and "node:npm_ci" in result.steps_run
    stamp = json.loads((work / ".venv/.oh-bros-hydrate.stamp").read_text(encoding="utf-8"))
    assert stamp["editable_root_verified"] is False  # `npm ci` lifecycle scripts can re-point it
    trust = json.loads(next((tmp_path / "cache/hydrate_trust").glob("*.json")).read_text(encoding="utf-8"))
    assert trust["editable_root_verified"] is False


def test_hydrate_node_only_reused_node_modules_still_filters_external_links(tmp_path: Path) -> None:
    work = tmp_path / "node-work"
    put(work / "package-lock.json", "{}")
    outside, inside = tmp_path / "outside", work / "inside-target"
    outside.mkdir()
    inside.mkdir()
    node_modules = work / "node_modules"
    node_modules.mkdir()
    _directory_link(node_modules / "borrowed", outside)
    _directory_link(node_modules / "own", inside)

    result = hydrate.hydrate_workspace(
        work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False,
        contract=ProjectContract(),
    )

    assert result.ok and result.steps_run == []
    assert "node_modules/borrowed" not in result.allowed_reparse_targets
    assert "node_modules/own" in result.allowed_reparse_targets


def test_hydrate_worker_stamp_cannot_forge_security_fields(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = _fake_python_workspace(tmp_path)
    verify_calls: list[Path] = []
    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)
    monkeypatch.setattr(
        hydrate, "_run_cmd", lambda argv, *, cwd, **kw: subprocess.CompletedProcess(argv, 0, "", "")
    )

    def verify(work_dir: Path, package_name: str | None = None, *, project_root: Path | None = None) -> tuple[bool, str]:
        verify_calls.append(work_dir)
        return True, "ok"

    monkeypatch.setattr(hydrate, "verify_python_editable_root", verify)
    args = dict(work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False,
                contract=ProjectContract())
    assert hydrate.hydrate_workspace(**args).ok
    stamp = work / ".venv/.oh-bros-hydrate.stamp"
    trust_path = next((tmp_path / "cache/hydrate_trust").glob("*.json"))

    def tamper_stamp() -> None:
        data = json.loads(stamp.read_text(encoding="utf-8"))
        data.update(editable_root_verified=True, allowed_reparse_targets={"node_modules": "C:/attacker"},
                    allowed_reparse_target_identities={"node_modules": {"target_dev": 1}})
        stamp.write_text(json.dumps(data), encoding="utf-8")

    # A worker-writable `.venv` stamp WITHOUT a matching Hub trust record must never warm-hit.
    tamper_stamp()
    trust_path.unlink()
    cold = hydrate.hydrate_workspace(**args)
    assert cold.ok and cold.steps_run[0] == "python:uv_sync"
    assert verify_calls == [work, work] and "node_modules" not in cold.allowed_reparse_targets
    assert trust_path.is_file()  # the cold path repairs the Hub-owned trust record

    tamper_stamp()
    trust = json.loads(trust_path.read_text(encoding="utf-8"))
    trust["core_digest"] = "0" * 64
    trust_path.write_text(json.dumps(trust), encoding="utf-8")
    cold = hydrate.hydrate_workspace(**args)
    assert cold.ok and cold.steps_run[0] == "python:uv_sync"
    assert cold.ok and verify_calls == [work, work, work]
    assert "node_modules" not in cold.allowed_reparse_targets


def test_hydrate_trust_cache_inside_worktree_is_never_read_or_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = _fake_python_workspace(tmp_path)
    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=work / "cache"))
    cfg = ProjectContract()
    core = hydrate._hydrate_stamp_core_payload(work, cfg)
    trust_path = hydrate._hydrate_trust_path(work)
    assert hydrate.is_path_within(trust_path, work)
    forged = {
        "core_digest": hydrate._hydrate_core_digest(core),
        "editable_root_verified": True,
        "head": hydrate._read_worktree_head(work) or "",
    }
    put(trust_path, json.dumps(forged))

    assert hydrate._read_hydrate_trust(work, core) is None
    hydrate._write_hydrate_stamp(work, cfg, editable_root_verified=True)
    assert json.loads(trust_path.read_text(encoding="utf-8")) == forged


def test_hydrate_editable_trust_invalidated_when_worktree_head_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = _fake_python_workspace(tmp_path)
    verify_calls: list[Path] = []
    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)
    monkeypatch.setattr(
        hydrate, "_run_cmd", lambda argv, *, cwd, **kw: subprocess.CompletedProcess(argv, 0, "", "")
    )

    def verify(work_dir: Path, package_name: str | None = None, *, project_root: Path | None = None) -> tuple[bool, str]:
        verify_calls.append(work_dir)
        return True, "ok"

    monkeypatch.setattr(hydrate, "verify_python_editable_root", verify)
    args = dict(work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False,
                contract=ProjectContract())
    assert hydrate.hydrate_workspace(**args).ok
    warm = hydrate.hydrate_workspace(**args)
    assert warm.steps_run == ["uv_sync:warm_hit", "python:editable_root_verified"]
    assert verify_calls == [work]  # same HEAD: the editable-root probe stays cached

    put(work / ".git" / "HEAD", "b" * 40 + "\n")
    moved = hydrate.hydrate_workspace(**args)
    assert moved.ok
    assert moved.steps_run == ["uv_sync:warm_hit", "python:editable_root_verified"]
    assert verify_calls == [work, work]  # another commit ALWAYS re-verifies editable_root
    trust = json.loads(next((tmp_path / "cache/hydrate_trust").glob("*.json")).read_text(encoding="utf-8"))
    assert trust["head"] == "b" * 40


def test_make_check_slot_root_stays_outside_work_dir_when_system_temp_is_inside(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = tmp_path / "work"
    inside_tmp = work / "tmp"
    inside_tmp.mkdir(parents=True)
    monkeypatch.setattr(verifier.tempfile, "gettempdir", lambda: str(inside_tmp))
    monkeypatch.setattr(verifier, "_IS_WINDOWS", False)
    monkeypatch.setattr(verifier, "resolve_paths", lambda: SimpleNamespace(cache_dir=work / "cache"))

    slot = verifier._make_check_slot_root(work)
    try:
        assert slot.is_dir()
        assert not verifier.is_path_within(slot, work)
        assert list(inside_tmp.iterdir()) == []
    finally:
        shutil.rmtree(slot, ignore_errors=True)


def test_hydrate_stamp_is_not_written_before_a_failed_editable_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = _fake_python_workspace(tmp_path)
    cfg = ProjectContract()
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)
    monkeypatch.setattr(
        hydrate, "_run_cmd", lambda argv, *, cwd, **kwargs: subprocess.CompletedProcess(argv, 0, "", "")
    )
    monkeypatch.setattr(hydrate, "verify_python_editable_root", lambda *a, **kw: (False, "guard failed"))

    result = hydrate.hydrate_workspace(
        work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False, contract=cfg
    )
    assert not result.ok and result.error == "guard failed"
    assert not (work / ".venv/.oh-bros-hydrate.stamp").exists()


def test_hydrate_venv_manifest_uses_scandir_and_keeps_standalone_pyc(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = _fake_python_workspace(tmp_path)
    site = work / ".venv/site-packages"
    for index in range(25):
        put(site / f"pkg/mod_{index}.py", f"VALUE = {index}\n")
    base = hydrate._compute_venv_manifest_digest(work)

    detector_calls = 0
    real_detector = hydrate.is_reparse_or_symlink

    def counted(path: Path) -> bool:
        nonlocal detector_calls
        detector_calls += 1
        return real_detector(path)

    monkeypatch.setattr(hydrate, "is_reparse_or_symlink", counted)
    assert hydrate._compute_venv_manifest_digest(work) == base
    # Only the venv root / pyvenv.cfg / bin dir / site-package roots are probed, never each of the 25 files.
    assert detector_calls <= 10

    put(site / "pkg/__pycache__/mod_0.cpython-312.pyc", b"BYTECODE")
    assert hydrate._compute_venv_manifest_digest(work) == base

    standalone = put(site / "vendor_only.pyc", b"PYC_V1")
    with_pyc = hydrate._compute_venv_manifest_digest(work)
    assert with_pyc != base
    standalone.write_bytes(b"PYC_V2")
    st = standalone.stat()
    os.utime(standalone, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))
    assert hydrate._compute_venv_manifest_digest(work) != with_pyc

    pth = put(site / "editable.pth", "import v1\n")
    with_pth = hydrate._compute_venv_manifest_digest(work)
    st = pth.stat()
    pth.write_bytes(b"import v2\n")  # same size + mtime: only the content hash can notice
    os.utime(pth, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert hydrate._compute_venv_manifest_digest(work) != with_pth


def test_hydrate_venv_manifest_hashes_symlinked_pth_target(tmp_path: Path) -> None:
    work = _fake_python_workspace(tmp_path)
    target = put(tmp_path / "editable.pth", "import v1\n")
    try:
        (work / ".venv/site-packages/editable.pth").symlink_to(target)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"file symlink unavailable: {exc}")
    before, st = hydrate._compute_venv_manifest_digest(work), target.stat()
    target.write_bytes(b"import v2\n")  # same size + mtime: only the target-content hash notices
    os.utime(target, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert hydrate._compute_venv_manifest_digest(work) != before


def test_hydrate_venv_manifest_never_caches_an_oversized_pth_target(tmp_path: Path) -> None:
    work = _fake_python_workspace(tmp_path)
    put(work / ".venv/site-packages/huge.pth", b"x" * (hydrate._PTH_HASH_MAX_BYTES + 1))
    # An oversized target is hashed via a random nonce, so two identical trees NEVER share a warm hit.
    assert hydrate._compute_venv_manifest_digest(work) != hydrate._compute_venv_manifest_digest(work)


def test_has_executable_pth_files_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    upper = _fake_python_workspace(tmp_path / "upper")
    put(upper / ".venv/site-packages/HOOK.PTH", "import upper_hook\n")  # Windows `.PTH` is executable
    assert hydrate._has_executable_pth_files(upper) is True
    oversized = _fake_python_workspace(tmp_path / "oversized")
    put(oversized / ".venv/site-packages/big.pth", b"#" * 64)  # no import line: only the size cap flags it
    monkeypatch.setattr(hydrate, "_PTH_HASH_MAX_BYTES", 32)
    assert hydrate._has_executable_pth_files(oversized) is True
    linked = _fake_python_workspace(tmp_path / "linked")
    try:
        (linked / ".venv/site-packages/editable.pth").symlink_to(put(tmp_path / "real.pth", "plain/path\n"))
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"file symlink unavailable: {exc}")
    assert hydrate._has_executable_pth_files(linked) is True  # link target bytes are never trusted


def test_has_executable_pth_files_fails_closed_on_open_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    broken = _fake_python_workspace(tmp_path / "broken")
    put(broken / ".venv/site-packages/plain.pth", "plain/path\n")
    assert hydrate._has_executable_pth_files(broken) is False

    def _boom(_path: object) -> object:
        raise OSError("open failed")

    monkeypatch.setattr(hydrate, "_open_regular_pth", _boom)
    assert hydrate._has_executable_pth_files(broken) is True  # ANY OSError must fail closed


def test_hydrate_custom_commands_authorize_only_links_they_create_or_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = _fake_python_workspace(tmp_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    node_modules = work / "node_modules"
    node_modules.mkdir()
    _directory_link(node_modules / "pre-existing", outside)

    def fake_run(argv, *, cwd, **kwargs):
        _directory_link(Path(cwd) / "node_modules" / "created", outside)  # `echo ok` happened to create one
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    monkeypatch.setattr(hydrate, "_run_cmd", fake_run)
    cfg = ProjectContract.model_validate({"hydration": {"mode": "custom", "custom_commands": ["echo ok"]}})

    result = hydrate.hydrate_workspace(
        work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False, contract=cfg,
    )

    assert result.ok
    assert "node_modules/created" in result.allowed_reparse_targets  # changed by custom_commands
    assert "node_modules/pre-existing" not in result.allowed_reparse_targets  # untouched external link


def test_hydrate_venv_manifest_digest_binds_link_targets(tmp_path: Path) -> None:
    work = _fake_python_workspace(tmp_path)
    link = work / ".venv/site-packages/linked_pkg"
    first, second = tmp_path / "first", tmp_path / "second"
    first.mkdir()
    second.mkdir()
    _directory_link(link, first)
    before = hydrate._compute_venv_manifest_digest(work)
    hydrate.remove_entry(link)
    _directory_link(link, second)
    assert hydrate._compute_venv_manifest_digest(work) != before


def test_hydrate_filters_links_per_fresh_env_dir_and_hub_trust(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = _fake_python_workspace(tmp_path)
    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)
    monkeypatch.setattr(hydrate, "_run_cmd", lambda argv, *, cwd, **kw: subprocess.CompletedProcess(argv, 0, "", ""))
    monkeypatch.setattr(hydrate, "verify_python_editable_root", lambda *a, **kw: (True, "ok"))
    outside, inside = tmp_path / "outside", work / "inside-target"
    outside.mkdir()
    inside.mkdir()
    _directory_link(work / ".venv/site-packages/fresh-link", inside)
    node_modules = work / "node_modules"
    node_modules.mkdir()
    _directory_link(node_modules / "borrowed", outside)
    _directory_link(node_modules / "own", inside)
    _directory_link(node_modules / "root", work)  # work_dir root is not a proper descendant

    result = hydrate.hydrate_workspace(
        work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False,
        contract=ProjectContract(),
    )

    assert result.ok and "python:uv_sync" in result.steps_run
    assert ".venv/site-packages/fresh-link" in result.allowed_reparse_targets  # freshly hydrated
    assert "node_modules/borrowed" not in result.allowed_reparse_targets  # untouched + external
    assert "node_modules/own" in result.allowed_reparse_targets  # inside work_dir
    assert "node_modules/root" not in result.allowed_reparse_targets  # never the work_dir root itself
    trust = json.loads(next((tmp_path / "cache/hydrate_trust").glob("*.json")).read_text(encoding="utf-8"))
    assert "node_modules/borrowed" not in trust["allowed_reparse_targets"]


def test_hydrate_uv_sync_does_not_authorize_pre_existing_external_venv_link(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    work = _fake_python_workspace(tmp_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    _directory_link(work / ".venv/site-packages/borrowed", outside)
    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)
    monkeypatch.setattr(hydrate, "_run_cmd", lambda argv, *, cwd, **kw: subprocess.CompletedProcess(argv, 0, "", ""))
    monkeypatch.setattr(hydrate, "verify_python_editable_root", lambda *a, **kw: (True, "ok"))

    result = hydrate.hydrate_workspace(
        work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False,
        contract=ProjectContract(),
    )

    assert result.ok and "python:uv_sync" in result.steps_run
    assert ".venv/site-packages/borrowed" not in result.allowed_reparse_targets
    trust = json.loads(hydrate._hydrate_trust_path(work).read_text(encoding="utf-8"))
    assert ".venv/site-packages/borrowed" not in trust["allowed_reparse_targets"]


def test_hydrate_hub_link_trust_survives_python_stamp_drift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    work = _fake_python_workspace(tmp_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    link = work / ".venv/site-packages/approved"
    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)

    def fake_run(argv, *, cwd, **kwargs):
        if not os.path.lexists(Path(cwd) / ".venv/site-packages/approved"):
            _directory_link(link, outside)  # `uv sync` creates the external store link on the cold run
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(hydrate, "_run_cmd", fake_run)
    monkeypatch.setattr(hydrate, "verify_python_editable_root", lambda *a, **kw: (True, "ok"))
    args = dict(work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False,
                contract=ProjectContract())

    first = hydrate.hydrate_workspace(**args)
    assert first.ok and ".venv/site-packages/approved" in first.allowed_reparse_targets
    trust = json.loads(hydrate._hydrate_trust_path(work).read_text(encoding="utf-8"))
    assert ".venv/site-packages/approved" in trust["allowed_reparse_targets"]

    put(work / "uv.lock", "lock-v2")  # core_digest drift forces a cold uv sync (no warm hit)
    drifted = hydrate.hydrate_workspace(**args)
    assert drifted.ok and drifted.steps_run[0] == "python:uv_sync"
    assert ".venv/site-packages/approved" in drifted.allowed_reparse_targets


def test_hydrate_custom_command_persists_external_link_trust_for_warm_reuse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    work = _fake_python_workspace(tmp_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    created = {"done": False}

    def fake_run(argv, *, cwd, **kwargs):
        if not created["done"]:
            created["done"] = True
            _directory_link(Path(cwd) / "node_modules" / "store", outside)
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    monkeypatch.setattr(hydrate, "_run_cmd", fake_run)
    cfg = ProjectContract.model_validate({"hydration": {"mode": "custom", "custom_commands": ["echo ok"]}})
    args = dict(work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False, contract=cfg)

    first = hydrate.hydrate_workspace(**args)
    assert first.ok and "node_modules/store" in first.allowed_reparse_targets
    trust = json.loads(hydrate._hydrate_trust_path(work).read_text(encoding="utf-8"))
    assert "node_modules/store" in trust["allowed_reparse_targets"]

    second = hydrate.hydrate_workspace(**args)  # the command no longer touches the link
    assert second.ok and second.steps_run == ["custom:echo ok"]
    assert "node_modules/store" in second.allowed_reparse_targets


def test_hydrate_node_install_cannot_authorize_venv_link_changed_after_uv_sync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    work = _fake_python_workspace(tmp_path)
    put(work / "package-lock.json", "{}")
    first, outside = tmp_path / "first", tmp_path / "outside"
    first.mkdir()
    outside.mkdir()
    link = work / ".venv/site-packages/relinked"
    _directory_link(link, first)

    def fake_run(argv, *, cwd, **kwargs):
        if "ci" in argv:
            hydrate.remove_entry(link)
            _directory_link(link, outside)  # Node lifecycle script rewrites a link uv never touched
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    monkeypatch.setattr(
        hydrate.shutil, "which",
        lambda name: "fixture-uv" if name == "uv" else ("fixture-npm" if name == "npm" else None),
    )
    monkeypatch.setattr(hydrate, "_run_cmd", fake_run)
    monkeypatch.setattr(hydrate, "verify_python_editable_root", lambda *a, **kw: (True, "ok"))

    result = hydrate.hydrate_workspace(
        work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False,
        contract=ProjectContract(),
    )

    assert result.ok and "python:uv_sync" in result.steps_run and "node:npm_ci" in result.steps_run
    assert ".venv/site-packages/relinked" not in result.allowed_reparse_targets


# ── P0-5: isolation scan fast-path ─────────────────────────────────────────


def _directory_link(link: Path, target: Path) -> None:
    link.parent.mkdir(parents=True, exist_ok=True)
    if os.name == "nt":
        import _winapi

        _winapi.CreateJunction(str(target), str(link))
    else:
        link.symlink_to(target, target_is_directory=True)


def test_scan_reparse_points_matches_targets_without_per_file_lstat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root, outside = tmp_path / "root", tmp_path / "outside"
    outside.mkdir()
    for index in range(30):
        put(root / f"src/file_{index}.py", "VALUE = 1\n")
    _directory_link(root / "node_modules", outside)

    file_lstat_calls = 0
    real_lstat = os.lstat

    def counted(path: object, *args: object, **kwargs: object) -> os.stat_result:
        nonlocal file_lstat_calls
        if Path(path).name.startswith("file_"):
            file_lstat_calls += 1
        return real_lstat(path, *args, **kwargs)

    monkeypatch.setattr(isolation.os, "lstat", counted)
    assert isolation.scan_reparse_points(root) == ["node_modules"]
    assert isolation.scan_reparse_points(root, allowed_targets={"node_modules": str(outside)}) == []
    # The 30 regular files are classified from DirEntry.stat metadata, never a per-file os.lstat.
    assert file_lstat_calls == 0


def test_scan_reparse_points_flags_git_links_as_violations(tmp_path: Path) -> None:
    root, outside = tmp_path / "root", tmp_path / "outside"
    outside.mkdir()
    _directory_link(root / ".git", outside)
    (root / "nested").mkdir()
    _directory_link(root / "nested" / ".git", outside)

    assert isolation.scan_reparse_points(root) == [".git", "nested/.git"]


def test_norm_link_target_keeps_literal_backslashes_on_posix(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(isolation, "IS_WINDOWS", False)
    assert isolation._norm_link_target("/tmp/root\\literal") == "/tmp/root\\literal"


def test_cached_and_scanned_links_reject_replaced_target_identity(tmp_path: Path) -> None:
    root, outside = tmp_path / "root", tmp_path / "outside"
    outside.mkdir()
    link = root / "node_modules"
    _directory_link(link, outside)
    expected_target = hydrate._norm_link_target(os.readlink(link))
    identity = hydrate._capture_reparse_target_identity(outside)
    assert identity is not None

    assert hydrate._cached_env_links_valid(root, {"node_modules": expected_target}, {"node_modules": identity})
    assert isolation.scan_reparse_points(
        root, {"node_modules"}, allowed_targets={"node_modules": expected_target},
        allowed_identities={"node_modules": identity},
    ) == []
    replaced = dict(identity, target_ino=identity["target_ino"] + 1)
    assert not hydrate._cached_env_links_valid(
        root, {"node_modules": expected_target}, {"node_modules": replaced}
    )
    assert isolation.scan_reparse_points(
        root, {"node_modules"}, allowed_targets={"node_modules": expected_target},
        allowed_identities={"node_modules": replaced},
    ) == ["node_modules"]


def test_workspace_modules_use_sys_platform() -> None:
    expected = sys.platform == "win32"
    assert hydrate.IS_WINDOWS is expected
    assert isolation.IS_WINDOWS is expected
    assert not hasattr(hydrate, "platform")
    assert not hasattr(isolation, "platform")


# ── P0-5: scope guard clean fast-path ──────────────────────────────────────


def test_scope_guard_clean_task_uses_one_git_view(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[Path] = []

    def view(work_dir: Path, base: str) -> tuple[set[str], set[str]]:
        calls.append(work_dir)
        return set(), set()

    monkeypatch.setattr(scope_guard, "_git_view", view)
    ws = isolation.PreparedWorkspace("git_worktree", tmp_path, tmp_path, base_commit="base")
    result = scope_guard._enforce_git(
        ws,
        isolation.WorkspaceObservation(),
        attempt_dir=tmp_path / "attempt",
        policy=scope_guard._Policy(
            read_only=False, write_scope=["src/**"], protected_paths=[], allow_dependency_changes=False
        ),
    )
    assert calls == [tmp_path]
    assert result.reverted_files == [] and result.revert_failures == []
    assert not (tmp_path / "attempt/reverted_out_of_scope.patch").exists()


# ── P0-5: worktree pool reset / clean stamp fast-path ──────────────────────


def _slot_with_detached_head(bucket: Path, name: str, base_commit: str) -> tuple[Path, Path]:
    slot = bucket / name
    slot.mkdir(parents=True)
    gitdir = bucket / "_gitdirs" / name
    gitdir.mkdir(parents=True)
    (gitdir / "HEAD").write_text(base_commit + "\n", encoding="utf-8")
    (gitdir / "index").write_bytes(b"DIRC")
    (slot / ".git").write_text(f"gitdir: {gitdir}\n", encoding="utf-8")
    return slot, gitdir


def test_pool_reset_pins_hooks_path_and_skips_redundant_hard_reset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[list[str]] = []

    def fake_git(cwd: Path, args: list[str], timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(worktree_pool, "_run_git", fake_git)
    pool = worktree_pool.WorktreePool()
    assert pool._reset_pooled_worktree(tmp_path / "slot", "base") is True
    # A repo `post-checkout` hook must never run while a pooled slot is reset (it could dirty a tracked file).
    assert calls[0] == [
        "-c", f"core.hooksPath={os.devnull}", "checkout", "--force", "--detach", "base",
    ]
    assert calls[1][:2] == ["clean", "-ffdx"]
    assert all("reset" not in args for args in calls)


def test_pool_reset_rejects_dirty_initialized_submodule(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[list[str]] = []

    def fake_git(cwd: Path, args: list[str], timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        # `git clean` leaves initialized submodule working trees alone; status must catch the dirt.
        if "status" in args:
            return subprocess.CompletedProcess(args, 0, " M deps/submodule\0", "")
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(worktree_pool, "_run_git", fake_git)
    pool = worktree_pool.WorktreePool()
    assert pool._reset_pooled_worktree(tmp_path / "slot", "base") is False
    assert calls[2] == ["status", "--porcelain", "--untracked-files=no", "--ignore-submodules=none"]
    assert all("reset" not in args for args in calls)


def test_pool_reset_rejects_clean_initialized_submodule(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[list[str]] = []

    def fake_git(cwd: Path, args: list[str], timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        if "submodule" in args:
            return subprocess.CompletedProcess(args, 0, " abc123 deps/submodule\n", "")
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(worktree_pool, "_run_git", fake_git)
    pool = worktree_pool.WorktreePool()
    assert pool._reset_pooled_worktree(tmp_path / "slot", "base") is False
    assert calls[2] == ["status", "--porcelain", "--untracked-files=no", "--ignore-submodules=none"]
    assert calls[3] == ["submodule", "status", "--recursive"]
    assert all("reset" not in args for args in calls)


def test_pool_reset_allows_uninitialized_submodule(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_git(cwd: Path, args: list[str], timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
        if "submodule" in args:
            return subprocess.CompletedProcess(args, 0, "-abc123 deps/submodule\n", "")
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(worktree_pool, "_run_git", fake_git)
    pool = worktree_pool.WorktreePool()
    assert pool._reset_pooled_worktree(tmp_path / "slot", "base") is True


def test_pool_reset_removes_untracked_nested_git_repository(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    assert worktree_pool._run_git(repo, ["init"]).returncode == 0
    put(repo / "tracked.txt", "clean\n")
    assert worktree_pool._run_git(repo, ["add", "."]).returncode == 0
    commit = worktree_pool._run_git(
        repo,
        [
            "-c", "user.name=PoolTest",
            "-c", "user.email=pool@example.invalid",
            "-c", "commit.gpgsign=false",
            "commit", "-m", "seed",
        ],
    )
    assert commit.returncode == 0, commit.stderr
    base = worktree_pool._run_git(repo, ["rev-parse", "HEAD"]).stdout.strip()

    bucket = tmp_path / "bucket"
    bucket.mkdir()
    slot = bucket / "slot-nested"
    added = worktree_pool._run_git(
        repo, ["-c", "core.longpaths=true", "worktree", "add", "--detach", str(slot), base]
    )
    assert added.returncode == 0, added.stderr
    nested = slot / "nested"
    nested.mkdir()
    assert worktree_pool._run_git(nested, ["init"]).returncode == 0
    put(nested / "hostile.txt", "junk\n")

    pool = worktree_pool.WorktreePool()
    assert pool._reset_pooled_worktree(slot, base) is True
    assert not nested.exists()  # `-ffdx` removes the embedded repo before `.clean.json` is written


def test_pool_release_stamp_lets_same_base_acquire_skip_reset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    bucket = tmp_path / "bucket"
    slot, _ = _slot_with_detached_head(bucket, "slot-clean", "base")
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    monkeypatch.setattr(worktree_pool, "pid_is_alive", lambda pid: True)
    monkeypatch.setattr(worktree_pool, "_has_tracked_env_files", lambda *a, **kw: False)
    pool = worktree_pool.WorktreePool()
    pool.max_pool = 1
    lock = pool._lock_path(bucket, slot)
    generation = pool._write_lock(lock, None, lease_mode="pid")
    pool._acquired[pool._slot_key(slot)] = (None, generation)
    monkeypatch.setattr(pool, "_reset_pooled_worktree", lambda *a, **kw: True)

    pool.release(repo_root=repo, work_dir=slot, base_commit="base")
    assert not lock.exists()
    assert pool._clean_stamp_matches(bucket, slot, "base") is True
    assert pool._clean_stamp_matches(bucket, slot, "other-base") is False

    resets: list[str] = []
    monkeypatch.setattr(pool, "_claim_free_slot", lambda *a, **kw: [(slot, generation)])
    monkeypatch.setattr(pool, "_reset_pooled_worktree", lambda *a, **kw: resets.append("reset") or True)
    acquired = pool.acquire(repo_root=repo, base_commit="base", target_dir=tmp_path / "unused")
    assert acquired == (slot, True)
    assert resets == []


def test_pool_clean_stamp_binds_tree_digest_and_legacy_marker_forces_reset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo, bucket = tmp_path / "repo", tmp_path / "bucket"
    repo.mkdir()
    slot, _ = _slot_with_detached_head(bucket, "slot-digest", "base")
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    monkeypatch.setattr(worktree_pool, "_has_tracked_env_files", lambda *a, **kw: False)
    pool = worktree_pool.WorktreePool()
    pool.max_pool = 1
    pool._write_clean_stamp(bucket, slot, "base")
    stamp = json.loads(pool._clean_stamp_path(bucket, slot).read_text(encoding="utf-8"))
    assert isinstance(stamp["tree_digest"], str) and stamp["tree_digest"]
    assert pool._clean_stamp_matches(bucket, slot, "base") is True
    put(slot / "nested/.git/HEAD", "ref: refs/heads/hostile\n")
    assert pool._clean_stamp_matches(bucket, slot, "base") is False  # a nested `.git` is never skipped

    monkeypatch.setattr(pool, "_clean_stamp_matches", lambda *a, **kw: True)
    put(slot / worktree_pool._LEGACY_MARKER, "stale")
    generation = pool._write_lock(pool._lock_path(bucket, slot), None, lease_mode="pid")
    monkeypatch.setattr(pool, "_claim_free_slot", lambda *a, **kw: [(slot, generation)])
    resets: list[Path] = []
    monkeypatch.setattr(pool, "_reset_pooled_worktree", lambda *a, **kw: resets.append(a[0]) or True)
    assert pool.acquire(repo_root=repo, base_commit="base", target_dir=tmp_path / "unused") == (slot, True)
    assert resets == [slot]  # a legacy busy marker forces a reset even with a matching clean stamp
    assert not (slot / worktree_pool._LEGACY_MARKER).exists()


def _pool_repo_with_slot(root: Path, *, tracked: dict[str, str] | None = None) -> tuple[Path, Path, Path, str]:
    root.mkdir(parents=True, exist_ok=True)
    repo, bucket = root / "repo", root / "bucket"
    repo.mkdir()
    assert worktree_pool._run_git(repo, ["init"]).returncode == 0
    put(repo / "tracked.txt", "AAAA\n")
    for name, body in (tracked or {}).items():
        put(repo / name, body)
    assert worktree_pool._run_git(repo, ["add", "-f", "."]).returncode == 0
    commit = ["-c", "user.name=PoolTest", "-c", "user.email=pool@example.invalid",
              "-c", "commit.gpgsign=false", "commit", "-m", "seed"]
    assert worktree_pool._run_git(repo, commit).returncode == 0
    base = worktree_pool._run_git(repo, ["rev-parse", "HEAD"]).stdout.strip()
    bucket.mkdir()
    slot = bucket / "slot-content"
    added = worktree_pool._run_git(
        repo, ["-c", "core.longpaths=true", "worktree", "add", "--detach", str(slot), base]
    )
    assert added.returncode == 0, added.stderr
    return repo, slot, bucket, base


def test_pool_clean_stamp_hashes_file_bytes_and_refuses_tracked_env_files(tmp_path: Path) -> None:
    _, slot, bucket, base = _pool_repo_with_slot(tmp_path / "plain")
    pool = worktree_pool.WorktreePool()
    pool._write_clean_stamp(bucket, slot, base)
    assert pool._clean_stamp_matches(bucket, slot, base) is True
    target, before = slot / "tracked.txt", (slot / "tracked.txt").stat()
    target.write_bytes(b"B" * (before.st_size - 1) + b"\n")  # same size/mtime, different bytes
    os.utime(target, ns=(before.st_atime_ns, before.st_mtime_ns))
    after = target.stat()
    assert (after.st_size, after.st_mtime_ns) == (before.st_size, before.st_mtime_ns)
    assert pool._clean_stamp_matches(bucket, slot, base) is False
    _, env_slot, env_bucket, env_base = _pool_repo_with_slot(
        tmp_path / "env", tracked={".venv/.gitignore": "*\n"}
    )
    pool._write_clean_stamp(env_bucket, env_slot, env_base)
    # A tracked file inside `_KEEP_EXCLUDES` survives `git clean` and is invisible to the tree digest.
    assert not pool._clean_stamp_path(env_bucket, env_slot).exists()
    assert pool._clean_stamp_matches(env_bucket, env_slot, env_base) is False


def test_pool_clean_stamp_hashes_nested_kept_env_dirs(tmp_path: Path) -> None:
    _, slot, bucket, base = _pool_repo_with_slot(
        tmp_path, tracked={"packages/app/node_modules/vendor.js": "AAAA\n"}
    )
    pool = worktree_pool.WorktreePool()
    pool._write_clean_stamp(bucket, slot, base)
    assert pool._clean_stamp_path(bucket, slot).exists()
    target = slot / "packages/app/node_modules/vendor.js"
    before = target.stat()
    target.write_bytes(b"B" * (before.st_size - 1) + b"\n")  # same size/mtime, different bytes
    os.utime(target, ns=(before.st_atime_ns, before.st_mtime_ns))
    after = target.stat()
    assert (after.st_size, after.st_mtime_ns) == (before.st_size, before.st_mtime_ns)
    assert pool._clean_stamp_matches(bucket, slot, base) is False


def test_pool_write_clean_stamp_short_circuits_oversized_index_and_bounds_env_probe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, slot, bucket, base = _pool_repo_with_slot(tmp_path)
    gitdir = worktree_pool._worktree_gitdir(slot)
    assert gitdir is not None
    calls: list[Path] = []
    with monkeypatch.context() as m:
        m.setattr(worktree_pool, "_has_tracked_env_files", lambda p: calls.append(p) or False)
        put(gitdir / "index", b"x" * (16 * 1024 * 1024 + 1))
        assert worktree_pool._worktree_index_digest(gitdir) is None
        pool = worktree_pool.WorktreePool()
        pool._write_clean_stamp(bucket, slot, base)
        assert calls == [] and not pool._clean_stamp_path(bucket, slot).exists()

    reads: list[int] = []
    proc = SimpleNamespace(
        stdout=SimpleNamespace(read=lambda n=-1: reads.append(n) or b"p", close=lambda: None),
        poll=lambda: 0,
        kill=lambda: None,
        wait=lambda timeout=None: 0,
    )
    monkeypatch.setattr(worktree_pool.subprocess, "Popen", lambda *a, **kw: proc)
    assert worktree_pool._has_tracked_env_files(slot) is True
    assert reads == [1]  # bounded: one byte, never the full listing


def test_pool_index_digest_refuses_split_index_in_gitdir_and_commondir(tmp_path: Path) -> None:
    _, slot, bucket, base = _pool_repo_with_slot(tmp_path)
    gitdir = worktree_pool._worktree_gitdir(slot)
    assert gitdir is not None
    pool = worktree_pool.WorktreePool()
    shared = put(gitdir / "sharedindex.deadbeef", b"")
    assert worktree_pool._worktree_index_digest(gitdir) is None
    pool._write_clean_stamp(bucket, slot, base)
    assert not pool._clean_stamp_path(bucket, slot).exists()  # fail closed: no clean stamp
    shared.unlink()
    raw = (gitdir / "commondir").read_text(encoding="utf-8").strip()
    common = Path(raw) if Path(raw).is_absolute() else gitdir / raw
    assert common != gitdir
    common_shared = put(common / "sharedindex.cafebabe", b"")
    assert worktree_pool._worktree_index_digest(gitdir) is None
    common_shared.unlink()
    assert (worktree_pool._worktree_index_digest(gitdir) or "").startswith("sha256:")


def test_pool_clean_stamp_binds_git_index_digest(tmp_path: Path) -> None:
    _, slot, bucket, base = _pool_repo_with_slot(tmp_path)
    pool = worktree_pool.WorktreePool()
    pool._write_clean_stamp(bucket, slot, base)
    stamp = json.loads(pool._clean_stamp_path(bucket, slot).read_text(encoding="utf-8"))
    assert stamp["index_digest"].startswith("sha256:") and pool._clean_stamp_matches(bucket, slot, base) is True
    assert worktree_pool._run_git(slot, ["rm", "--cached", "tracked.txt"]).returncode == 0
    assert (slot / "tracked.txt").read_text(encoding="utf-8") == "AAAA\n"
    assert pool._clean_stamp_matches(bucket, slot, base) is False
    pool._write_clean_stamp(bucket, slot, base)  # rebind the stamp to the rewritten index
    gitdir = worktree_pool._worktree_gitdir(slot)
    assert gitdir is not None
    (gitdir / "index").unlink()
    assert pool._clean_stamp_matches(bucket, slot, base) is False  # "missing" never matches a digest


def test_pool_poisoned_destroy_failure_keeps_maintenance_lock(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo, bucket = tmp_path / "repo", tmp_path / "bucket"
    repo.mkdir()
    gitdir = put(tmp_path / "gitdir/HEAD", "base\n").parent
    slot = put(bucket / "slot-poisoned/.git", f"gitdir: {gitdir}\n").parent
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    pool = worktree_pool.WorktreePool()
    pool.max_pool = 1
    lock = pool._lock_path(bucket, slot)
    pool._acquired[pool._slot_key(slot)] = (None, pool._write_lock(lock, None, lease_mode="pid"))

    def timeout(repo_root: Path, work_dir: Path) -> None:
        raise subprocess.TimeoutExpired(["git", "worktree", "remove"], 1)

    monkeypatch.setattr(pool, "_destroy_worktree", timeout)
    with pytest.raises(subprocess.TimeoutExpired):
        pool.release(repo_root=repo, work_dir=slot, base_commit="base", poisoned=True)
    assert slot.exists() and lock.exists()  # a still-present poisoned slot keeps its maintenance lock
    target = tmp_path / "fresh"
    monkeypatch.setattr(pool, "_create_fixed_path_slot", lambda *a, **kw: None)
    monkeypatch.setattr(worktree_pool, "_run_git",
                        lambda c, a, timeout=30.0: subprocess.CompletedProcess(a, 0, "", ""))
    assert pool.acquire(repo_root=repo, base_commit="base", target_dir=target) == (target, False)


def test_pool_destroy_state_machine_defers_borrow_and_retries_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo, bucket = tmp_path / "repo", tmp_path / "bucket"
    repo.mkdir()
    bucket.mkdir()
    gitdir = put(tmp_path / "gitdir/HEAD", "base\n").parent
    slot = put(bucket / "slot-doomed/.git", f"gitdir: {gitdir}\n").parent
    ledger = Ledger(tmp_path / "ledger.sqlite")
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    monkeypatch.setattr(
        worktree_pool, "_run_git", lambda c, a, timeout=30.0: subprocess.CompletedProcess(a, 0, "", "")
    )
    pool = worktree_pool.WorktreePool(ledger)
    pool.max_pool = 1
    lock = pool._lock_path(bucket, slot)
    pool._acquired[pool._slot_key(slot)] = (None, pool._write_lock(lock, None, lease_mode="pid"))

    with monkeypatch.context() as m:
        def deny(path: Path) -> None:
            raise PermissionError("still locked")

        m.setattr(worktree_pool, "remove_entry", deny)
        pool.release(repo_root=repo, work_dir=slot, base_commit="base", poisoned=True)
        assert slot.exists() and (pool._read_lock(lock) or {}).get("lease_mode") == "destroy"
        assert len(ledger.list_cleanup_queue()) == 1
        assert pool.drain_cleanup_queue(repo) == 0  # live releaser + failing delete: item is kept
        assert len(ledger.list_cleanup_queue()) == 1
        assert (pool._read_lock(lock) or {}).get("lease_mode") == "destroy"

    target = tmp_path / "fresh"
    monkeypatch.setattr(pool, "_create_fixed_path_slot", lambda *a, **kw: None)
    monkeypatch.setattr(worktree_pool, "pid_is_alive", lambda pid: False)  # a dead PID never frees it
    assert pool.acquire(repo_root=repo, base_commit="base", target_dir=target) == (target, False)
    assert slot.exists() and (pool._read_lock(lock) or {}).get("lease_mode") == "destroy"

    assert pool.drain_cleanup_queue(repo) == 1
    assert not slot.exists() and not lock.exists()
    assert ledger.list_cleanup_queue() == []


def test_pool_poisoned_release_pins_destroying_under_bucket_mutex(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bucket = tmp_path / "bucket"
    slot, _ = _slot_with_detached_head(bucket, "slot-atomic", "base")
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    pool, modes = worktree_pool.WorktreePool(), []
    lock, real_write = pool._lock_path(bucket, slot), pool._write_lock
    pool._acquired[pool._slot_key(slot)] = (None, real_write(lock, None, lease_mode="pid"))

    def spy(lock_path: Path, task_id: str | None, lease_mode: str = "pid") -> str:
        modes.append(lease_mode)
        return real_write(lock_path, task_id, lease_mode=lease_mode)  # type: ignore[arg-type]

    monkeypatch.setattr(pool, "_write_lock", spy)
    monkeypatch.setattr(pool, "_destroy_worktree", lambda r, p: modes.append(str((pool._read_lock(lock) or {}).get("lease_mode"))))
    pool.release(repo_root=tmp_path / "repo", work_dir=slot, base_commit="base", poisoned=True)
    assert modes[:2] == ["destroying", "destroying"] and "pid" not in modes
    assert (pool._read_lock(lock) or {}).get("lease_mode") == "destroy"


def test_pool_reclaims_orphaned_destroy_locks_without_queue_entry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo, original, bucket, base = _pool_repo_with_slot(tmp_path)
    assert worktree_pool._run_git(repo, ["worktree", "remove", "--force", str(original)]).returncode == 0
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    monkeypatch.setattr(worktree_pool, "pid_is_alive", lambda pid: False)
    pool = worktree_pool.WorktreePool(Ledger(tmp_path / "ledger.sqlite"))
    pool.max_pool = 1
    orphan = put(bucket / "slot-orphan/debris.txt", "leftover\n").parent
    orphan_lock = pool._lock_path(bucket, orphan)
    put(orphan_lock, json.dumps({"pid": 999999, "lease_mode": "destroying", "generation": "dead"}))
    acquired, from_pool = pool.acquire(repo_root=repo, base_commit=base, target_dir=tmp_path / "cold")
    assert not from_pool and acquired.parent == bucket and not orphan.exists() and not orphan_lock.exists()
    orphan2 = put(bucket / "slot-orphan2/debris.txt", "leftover\n").parent
    orphan2_lock = pool._lock_path(bucket, orphan2)
    put(orphan2_lock, json.dumps({"pid": 999999, "lease_mode": "destroy", "generation": "settled"}))
    assert pool.drain_cleanup_queue(repo) == 1 and not orphan2.exists() and not orphan2_lock.exists()


def test_pool_cold_adoption_venv_cleanup_failure_keeps_destroy_lock(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo, slot, bucket, base = _pool_repo_with_slot(tmp_path)
    put(slot / ".venv/keep.txt", "stale\n")
    cold = tmp_path / "cold"
    assert worktree_pool._run_git(repo, ["worktree", "move", str(slot), str(cold)]).returncode == 0
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    ledger = Ledger(tmp_path / "ledger.sqlite")
    pool, real_rmtree, modes = worktree_pool.WorktreePool(ledger), shutil.rmtree, []
    pool.max_pool = 1

    def deny_venv(path: object, *args: object, **kwargs: object) -> None:
        if Path(path).name == ".venv":
            raise PermissionError("venv still locked")
        real_rmtree(path, *args, **kwargs)  # type: ignore[arg-type]

    def failed_destroy(repo_root: Path, path: Path) -> None:
        modes.append(str((pool._read_lock(pool._lock_path(bucket, path)) or {}).get("lease_mode")))
        ledger.enqueue_cleanup(str(path), "git_worktree", "locked")

    def deny_remove(path: Path) -> None:
        raise PermissionError("still locked")

    monkeypatch.setattr(worktree_pool.shutil, "rmtree", deny_venv)
    monkeypatch.setattr(pool, "_destroy_worktree", failed_destroy)
    pool.release(repo_root=repo, work_dir=cold, base_commit=base)
    adopted = next(p for p in bucket.iterdir() if p.is_dir() and p.name != worktree_pool._LOCKS_DIRNAME)
    lock = pool._lock_path(bucket, adopted)
    assert modes == ["destroying"] and (pool._read_lock(lock) or {}).get("lease_mode") == "destroy"
    assert [Path(i["path"]) for i in ledger.list_cleanup_queue()] == [adopted]
    target = tmp_path / "fresh"
    assert pool.acquire(repo_root=repo, base_commit=base, target_dir=target) == (target, False)
    assert adopted.exists() and (pool._read_lock(lock) or {}).get("lease_mode") == "destroy"
    monkeypatch.setattr(worktree_pool, "_run_git", lambda c, a, timeout=30.0: subprocess.CompletedProcess(a, 0, "", ""))
    monkeypatch.setattr(worktree_pool, "remove_entry", deny_remove)
    assert pool.drain_cleanup_queue(repo) == 0 and len(ledger.list_cleanup_queue()) == 1
    assert (pool._read_lock(lock) or {}).get("lease_mode") == "destroy"
    monkeypatch.setattr(worktree_pool, "remove_entry", hydrate.remove_entry)
    assert pool.drain_cleanup_queue(repo) == 1 and not adopted.exists() and not lock.exists()


def test_pool_missing_index_fails_closed_without_clean_stamp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _, slot, bucket, base = _pool_repo_with_slot(tmp_path)
    gitdir = worktree_pool._worktree_gitdir(slot)
    assert gitdir is not None
    (gitdir / "index").unlink()
    pool = worktree_pool.WorktreePool()
    monkeypatch.setattr(worktree_pool, "_has_tracked_env_files", lambda *a, **kw: False)
    assert worktree_pool._worktree_index_digest(gitdir) is None
    pool._write_clean_stamp(bucket, slot, base)
    stamp = pool._clean_stamp_path(bucket, slot)
    assert not stamp.exists()
    put(stamp, json.dumps({"clean": True, "base_commit": base, "head": base, "tree_digest": "forged", "index_digest": "missing"}))
    assert pool._clean_stamp_matches(bucket, slot, base) is False


def test_pool_tree_digest_bounds_wide_directory_before_sorting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[int] = []

    class WideScan:
        def __enter__(self) -> WideScan:
            return self

        def __exit__(self, *args: object) -> bool:
            return False

        def __iter__(self):
            for index in range(10000):
                seen.append(index)
                yield SimpleNamespace(name=f"entry-{index:05d}")

    monkeypatch.setattr(worktree_pool.os, "scandir", lambda path: WideScan())
    assert worktree_pool._worktree_tree_digest(tmp_path, max_entries=4) is None
    assert len(seen) == 5  # aborted on the 5th name: no 10k-entry materialization/sort


def test_pool_reset_timeout_and_release_exception_never_leak_maintenance_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = worktree_pool.WorktreePool()

    def timeout(cwd: Path, args: list[str], timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
        raise subprocess.TimeoutExpired(args, 1)

    monkeypatch.setattr(worktree_pool, "_run_git", timeout)
    assert pool._reset_pooled_worktree(tmp_path / "slot", "base") is False

    repo, bucket = tmp_path / "repo", tmp_path / "bucket"
    repo.mkdir()
    slot, _ = _slot_with_detached_head(bucket, "slot-lock", "base")
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    lock = pool._lock_path(bucket, slot)
    generation = pool._write_lock(lock, None, lease_mode="pid")
    pool._acquired[pool._slot_key(slot)] = (None, generation)

    def explode(*args: object, **kwargs: object) -> bool:
        raise RuntimeError("unexpected reset failure")

    monkeypatch.setattr(pool, "_reset_pooled_worktree", explode)
    with pytest.raises(RuntimeError):
        pool.release(repo_root=repo, work_dir=slot, base_commit="base")
    assert not lock.exists()  # `finally` always releases the maintenance PID lock


def test_pool_acquire_clears_clean_stamp_so_dead_borrower_reset_drops_dirty_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    assert worktree_pool._run_git(repo, ["init"]).returncode == 0
    put(repo / "tracked.txt", "clean\n")
    assert worktree_pool._run_git(repo, ["add", "."]).returncode == 0
    commit = worktree_pool._run_git(
        repo,
        [
            "-c", "user.name=PoolTest",
            "-c", "user.email=pool@example.invalid",
            "-c", "commit.gpgsign=false",
            "commit", "-m", "seed",
        ],
    )
    assert commit.returncode == 0, commit.stderr
    base = worktree_pool._run_git(repo, ["rev-parse", "HEAD"]).stdout.strip()

    bucket = tmp_path / "bucket"
    bucket.mkdir()
    slot = bucket / "slot-clean"
    added = worktree_pool._run_git(
        repo, ["-c", "core.longpaths=true", "worktree", "add", "--detach", str(slot), base]
    )
    assert added.returncode == 0, added.stderr
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)

    pool = worktree_pool.WorktreePool()
    pool.max_pool = 1
    pool._write_clean_stamp(bucket, slot, base)
    stamp = pool._clean_stamp_path(bucket, slot)
    assert stamp.exists()

    assert pool.acquire(repo_root=repo, base_commit=base, target_dir=tmp_path / "first") == (slot, True)
    assert not stamp.exists()  # the borrower consumes the stamp instead of leaving it for the next one

    dirty = put(slot / "dirty.txt", "leaked\n")
    monkeypatch.setattr(worktree_pool, "pid_is_alive", lambda pid: False)  # borrower crashed: dead PID, no release()
    next_pool = worktree_pool.WorktreePool()
    next_pool.max_pool = 1
    assert next_pool.acquire(repo_root=repo, base_commit=base, target_dir=tmp_path / "second") == (slot, True)
    assert not dirty.exists()
    assert not stamp.exists()

    stale_dirty = put(slot / "stale-dirty.txt", "leaked again\n")
    next_pool._write_clean_stamp(bucket, slot, "stale-base")
    assert stamp.exists()
    third_pool = worktree_pool.WorktreePool()
    third_pool.max_pool = 1
    assert third_pool.acquire(repo_root=repo, base_commit=base, target_dir=tmp_path / "third") == (slot, True)
    assert not stale_dirty.exists()
    assert not stamp.exists()  # a stale stamp never survives the reset

    def deny(*args: object, **kwargs: object) -> None:
        raise PermissionError("dangling symlink unlink denied")

    monkeypatch.setattr(Path, "unlink", deny)
    assert pool._remove_clean_stamp(bucket, slot) is False  # OSError is never "cleared"


def test_pool_acquire_refuses_slot_when_clean_stamp_cannot_be_removed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, bucket = tmp_path / "repo", tmp_path / "bucket"
    repo.mkdir()
    bucket.mkdir()
    slot, _ = _slot_with_detached_head(bucket, "slot-stuck", "base")
    target = tmp_path / "fresh"
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    pool = worktree_pool.WorktreePool()
    pool.max_pool = 1
    generation = pool._write_lock(pool._lock_path(bucket, slot), None, lease_mode="pid")
    claims = [[(slot, generation)]]
    destroyed: list[Path] = []
    resets: list[Path] = []
    monkeypatch.setattr(pool, "_claim_free_slot", lambda *a, **kw: claims.pop(0) if claims else [])
    monkeypatch.setattr(pool, "_remove_clean_stamp", lambda *a, **kw: False)
    monkeypatch.setattr(pool, "_reset_pooled_worktree", lambda *a, **kw: resets.append(a[0]) or True)
    monkeypatch.setattr(pool, "_destroy_worktree", lambda repo_root, path: destroyed.append(path))
    monkeypatch.setattr(pool, "_create_fixed_path_slot", lambda *a, **kw: None)
    monkeypatch.setattr(
        worktree_pool, "_run_git", lambda cwd, args, timeout=30.0: subprocess.CompletedProcess(args, 0, "", "")
    )

    assert pool.acquire(repo_root=repo, base_commit="base", target_dir=target) == (target, False)
    assert destroyed == [slot] and resets == []
    assert pool._lock_path(bucket, slot).exists()  # partial destroy leaving `slot` on disk keeps its lock


# ── P0-5: context pack fast-paths ─────────────────────────────────────────


def test_context_pack_assume_clean_and_empty_symbol_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = tmp_path / "work"
    put(work / "src/app.py", "VALUE = 1\n")
    brief = TaskBrief(goal="fast path", write_scope=["src/app.py"])
    contract = ProjectContract()

    dirty_calls: list[Path] = []

    def dirty(work_dir: Path) -> tuple[list[str], bool]:
        dirty_calls.append(work_dir)
        return [], True

    walk_calls: list[Path] = []

    def walk(work_dir: Path, work_resolved: Path, *, max_files: int = 2000) -> list[str]:
        walk_calls.append(work_dir)
        return ["src/app.py"]

    monkeypatch.setattr(context_pack, "_git_dirty_paths", dirty)
    monkeypatch.setattr(context_pack, "_safe_walk_files", walk)

    pack = context_pack.build_context_pack(
        work_dir=work,
        project_root=work,
        base_commit="base",
        brief=brief,
        contract=contract,
        assume_clean=True,
    )
    assert pack.base_commit == "base" and "VALUE = 1" in pack.rendered_markdown
    assert dirty_calls == []
    assert walk_calls == []  # no symbol definitions -> no caller walk


def test_hash_pth_target_never_opens_a_non_regular_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    work = _fake_python_workspace(tmp_path)
    pth = put(work / ".venv/site-packages/hook.pth", "plain/path\n")
    seen_flags, opened = [], set()
    real_open, real_fstat = os.open, os.fstat

    def spy_open(path: object, flags: int, *a: object, **kw: object) -> int:
        fd = real_open(path, flags, *a, **kw)  # type: ignore[arg-type]
        if Path(str(path)) == pth:
            seen_flags.append(flags)
            opened.add(fd)
        return fd

    monkeypatch.setattr(hydrate.os, "open", spy_open)
    monkeypatch.setattr(hydrate.os, "fstat", lambda fd: SimpleNamespace(st_mode=hydrate.stat.S_IFIFO) if fd in opened else real_fstat(fd))
    monkeypatch.setattr(hydrate.os, "fdopen", lambda *a, **k: pytest.fail("non-regular .pth must not be read"))
    first, second = hashlib.sha256(), hashlib.sha256()
    hydrate._hash_pth_target(first, str(pth))
    hydrate._hash_pth_target(second, str(pth))
    assert first.digest() != second.digest() and hydrate._has_executable_pth_files(work) is True
    assert seen_flags and all((f & getattr(os, "O_NONBLOCK", 0)) == getattr(os, "O_NONBLOCK", 0) for f in seen_flags)


def test_hydrate_symlinked_site_reused_worktree_and_symlinked_venv_stamp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    work = _fake_python_workspace(tmp_path)
    verify_calls: list[Path] = []
    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)
    monkeypatch.setattr(hydrate, "_run_cmd", lambda argv, *, cwd, **kw: subprocess.CompletedProcess(argv, 0, "", ""))
    monkeypatch.setattr(hydrate, "verify_python_editable_root", lambda w, *a, **kw: (verify_calls.append(w), (True, "ok"))[1])
    args = dict(work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False, contract=ProjectContract())
    assert hydrate.hydrate_workspace(**args).ok and verify_calls == [work]
    assert hydrate.hydrate_workspace(**args, reused_worktree=True).ok and verify_calls == [work, work]

    shutil.rmtree(work / ".venv/site-packages")
    (tmp_path / "ext-site").mkdir()
    _directory_link(work / ".venv/site-packages", tmp_path / "ext-site")
    assert hydrate._has_executable_pth_files(work) is True
    assert hydrate.hydrate_workspace(**args).ok and hydrate.hydrate_workspace(**args).steps_run[0] == "uv_sync:warm_hit"
    assert verify_calls == [work, work, work, work]

    ext_venv, work2 = tmp_path / "ext-venv", _fake_python_workspace(tmp_path / "w2")
    ext_venv.mkdir()
    cfg = ProjectContract.model_validate({"hydration": {"mode": "auto", "custom_commands": ["swap-venv"]}})

    def swap_on_custom(argv: list[str], *, cwd: Path, **kw: object) -> subprocess.CompletedProcess[str]:
        if any("swap-venv" in str(a) for a in argv):
            shutil.rmtree(cwd / ".venv")
            _directory_link(cwd / ".venv", ext_venv)
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(hydrate, "_run_cmd", swap_on_custom)
    assert hydrate.hydrate_workspace(work_dir=work2, project_root=work2, attempt_dir=tmp_path / "a2", read_only=False, contract=cfg).ok
    assert not (ext_venv / ".oh-bros-hydrate.stamp").exists()


def test_worktree_add_pins_hooks_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    assert isolation._run_git(repo, ["init"]).returncode == 0
    put(repo / "tracked.txt", "clean\n")
    assert isolation._run_git(repo, ["add", "."]).returncode == 0
    assert isolation._run_git(repo, ["-c", "user.name=T", "-c", "user.email=t@e.invalid", "-c", "commit.gpgsign=false", "commit", "-m", "s"]).returncode == 0
    base = isolation._run_git(repo, ["rev-parse", "HEAD"]).stdout.strip()
    git_cmds: list[list[str]] = []
    real_run = isolation.subprocess.run
    monkeypatch.setattr(isolation.subprocess, "run", lambda cmd, *a, **kw: (git_cmds.append(list(cmd)), real_run(cmd, *a, **kw))[1])
    ws = isolation.prepare_isolated_workspace(project_root=repo, run_id="run", task_id="t1", attempt=1, disposable=True)
    pool = worktree_pool.WorktreePool()
    slot, _ = pool.acquire(repo_root=repo, base_commit=base, target_dir=tmp_path / "cold1", allow_pool=True)
    cold, _ = pool.acquire(repo_root=repo, base_commit=base, target_dir=tmp_path / "cold2", allow_pool=False)
    add_cmds = [c for c in git_cmds if "worktree" in c and "add" in c]
    assert len(add_cmds) == 3 and all(f"core.hooksPath={os.devnull}" in c for c in add_cmds)
    for d in (ws.work_dir, slot, cold):
        pool._destroy_worktree(repo, d)


def test_hydrate_executable_pth_forces_editable_probe_on_warm_hit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    work = _fake_python_workspace(tmp_path)
    put(work / ".venv/site-packages/finder.pth", "import finder_hook\n")
    verify_calls: list[Path] = []
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)
    monkeypatch.setattr(hydrate, "_run_cmd", lambda argv, *, cwd, **kw: subprocess.CompletedProcess(argv, 0, "", ""))

    def verify(work_dir: Path, package_name: str | None = None, *, project_root: Path | None = None) -> tuple[bool, str]:
        verify_calls.append(work_dir)
        return True, "ok"

    monkeypatch.setattr(hydrate, "verify_python_editable_root", verify)
    args = dict(work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False,
                contract=ProjectContract())
    assert hydrate.hydrate_workspace(**args).ok
    warm = hydrate.hydrate_workspace(**args)
    assert warm.ok and warm.steps_run[0] == "uv_sync:warm_hit"
    assert verify_calls == [work, work]  # executable finder .py is unhashed: always re-probe


def test_hydrate_deleted_venv_share_cached_link_invalidates_stamp_env_info(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    work = _fake_python_workspace(tmp_path)
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)
    monkeypatch.setattr(hydrate, "_run_cmd", lambda argv, *, cwd, **kw: subprocess.CompletedProcess(argv, 0, "", ""))
    monkeypatch.setattr(hydrate, "verify_python_editable_root", lambda *a, **kw: (True, "ok"))
    inside = work / "inside-target"
    inside.mkdir()
    link = work / ".venv/share/borrowed"
    _directory_link(link, inside)
    args = dict(work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False,
                contract=ProjectContract())
    cold = hydrate.hydrate_workspace(**args)
    assert cold.ok and ".venv/share/borrowed" in cold.allowed_reparse_targets
    if os.name == "nt":
        os.rmdir(link)  # junction directory
    else:
        link.unlink()
    warm = hydrate.hydrate_workspace(**args)
    assert warm.ok and warm.steps_run[0] == "uv_sync:warm_hit"
    assert ".venv/share/borrowed" not in warm.allowed_reparse_targets  # deleted link never stays trusted


@pytest.mark.skipif(sys.platform != "win32", reason="kernel32 is only available on Windows")
def test_context_pack_caches_kernel32_handle() -> None:
    first = context_pack._kernel32()
    assert context_pack._KERNEL32 is first
    assert context_pack._kernel32() is first


def test_read_worktree_head_rejects_oversized_and_non_regular_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    work, linked, gitdir = tmp_path / "wt", tmp_path / "linked", tmp_path / "gitdir"
    put(work / ".git" / "HEAD", "a" * 40 + "\n")
    put(gitdir / "HEAD", "b" * 40 + "\n")
    put(linked / ".git", f"gitdir: {gitdir}\n")
    assert hydrate._read_worktree_head(work) == "a" * 40 and hydrate._read_worktree_head(linked) == "b" * 40
    put(work / ".git" / "HEAD", "a" * 4097)
    put(linked / ".git", f"gitdir: {gitdir}\n" + " " * 4097)
    assert hydrate._read_worktree_head(work) is None and hydrate._read_worktree_head(linked) is None
    put(work / ".git" / "HEAD", "a" * 40 + "\n")
    put(linked / ".git", f"gitdir: {gitdir}\n")
    opened, real_open, real_fstat = set(), os.open, os.fstat
    def spy_open(path: object, flags: int, *a: object, **kw: object) -> int:
        fd = real_open(path, flags, *a, **kw)  # type: ignore[arg-type]
        if Path(str(path)) in {work / ".git" / "HEAD", linked / ".git"}:
            opened.add(fd)
        return fd
    monkeypatch.setattr(hydrate.os, "open", spy_open)
    monkeypatch.setattr(hydrate.os, "fstat", lambda fd: SimpleNamespace(st_mode=hydrate.stat.S_IFIFO) if fd in opened else real_fstat(fd))
    assert hydrate._read_worktree_head(work) is None and hydrate._read_worktree_head(linked) is None


def test_reused_worktree_never_publishes_editable_trust_into_hub_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    work = _fake_python_workspace(tmp_path)
    verify_calls: list[Path] = []
    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)
    monkeypatch.setattr(hydrate, "_run_cmd", lambda argv, *, cwd, **kw: subprocess.CompletedProcess(argv, 0, "", ""))
    monkeypatch.setattr(hydrate, "verify_python_editable_root", lambda w, *a, **kw: (verify_calls.append(w), (True, "ok"))[1])
    args = dict(work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False, contract=ProjectContract())
    trust_path = hydrate._hydrate_trust_path(work)
    assert hydrate.hydrate_workspace(**args, reused_worktree=True).ok and verify_calls == [work] and not trust_path.exists()
    hydrate._write_hydrate_stamp(work, ProjectContract(), editable_root_verified=False)
    assert hydrate.hydrate_workspace(**args, reused_worktree=True).ok and verify_calls == [work, work]
    assert json.loads(trust_path.read_text(encoding="utf-8"))["editable_root_verified"] is False
    assert hydrate.hydrate_workspace(**args, reused_worktree=False).ok and verify_calls == [work, work, work]


def test_pool_worktree_head_and_clean_stamp_reject_oversized_or_non_regular_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bucket, main, pool = tmp_path / "b", tmp_path / "main", worktree_pool.WorktreePool()
    monkeypatch.setattr(worktree_pool, "_has_tracked_env_files", lambda *a, **kw: False)
    linked, gitdir = _slot_with_detached_head(bucket, "linked", "b" * 40)
    put(main / ".git/HEAD", "a" * 40 + "\n")
    assert pool._worktree_head(main) == "a" * 40 and pool._worktree_head(linked) == "b" * 40
    put(main / ".git/HEAD", "a" * 4097)
    put(linked / ".git", f"gitdir: {gitdir}\n" + " " * 4097)
    _directory_link(tmp_path / "link_slot/.git", gitdir)
    assert pool._worktree_head(main) is None and pool._worktree_head(linked) is None and pool._worktree_head(tmp_path / "link_slot") is None
    put(main / ".git/HEAD", "a" * 40 + "\n")
    put(linked / ".git", f"gitdir: {gitdir}\n")
    stamp = pool._clean_stamp_path(bucket, linked)
    put(stamp, json.dumps({"clean": True, "base_commit": "b" * 40, "head": "b" * 40, "pad": "x" * 4097}))
    assert pool._clean_stamp_matches(bucket, linked, "b" * 40) is False
    pool._write_clean_stamp(bucket, linked, "b" * 40)
    opened, real_open, real_fstat = set(), os.open, os.fstat
    monkeypatch.setattr(hydrate.os, "open", lambda p, f, *a, **kw: (fd := real_open(p, f, *a, **kw), opened.add(fd) if Path(str(p)) in {main / ".git/HEAD", linked / ".git", stamp} else None)[0])
    monkeypatch.setattr(hydrate.os, "fstat", lambda fd: SimpleNamespace(st_mode=hydrate.stat.S_IFIFO) if fd in opened else real_fstat(fd))
    assert pool._worktree_head(main) is None and pool._worktree_head(linked) is None and not pool._clean_stamp_matches(bucket, linked, "b" * 40)


def test_pool_cold_adoption_omits_clean_stamp_so_first_borrow_restores_tracked_venv(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo, bucket, cold = tmp_path / "repo", tmp_path / "bucket", tmp_path / "cold"
    put(repo / ".venv/.gitignore", "*\n")
    for args in (["init"], ["add", "-f", ".venv/.gitignore"], ["-c", "user.name=T", "-c", "user.email=t@e.invalid", "-c", "commit.gpgsign=false", "commit", "-m", "s"]):
        assert worktree_pool._run_git(repo, args).returncode == 0
    base = worktree_pool._run_git(repo, ["rev-parse", "HEAD"]).stdout.strip()
    assert worktree_pool._run_git(repo, ["worktree", "add", "--detach", str(cold), base]).returncode == 0
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    pool = worktree_pool.WorktreePool()
    pool.max_pool = 1
    pool.release(repo_root=repo, work_dir=cold, base_commit=base)
    adopted = next(p for p in bucket.iterdir() if p.is_dir() and p.name != worktree_pool._LOCKS_DIRNAME)
    assert not (adopted / ".venv").exists() and not pool._clean_stamp_path(bucket, adopted).exists()
    assert pool.acquire(repo_root=repo, base_commit=base, target_dir=tmp_path / "unused") == (adopted, True) and (adopted / ".venv/.gitignore").is_file()


def test_has_executable_pth_files_rejects_external_pure_path_roots(tmp_path: Path) -> None:
    work, outside = _fake_python_workspace(tmp_path), tmp_path / "outside_src"
    (work / "src").mkdir()
    outside.mkdir()
    pth = put(work / ".venv/site-packages/editable.pth", f"# comment\n\n{work / 'src'}\n")
    assert hydrate._has_executable_pth_files(work) is False
    for raw in (f"{outside}\n", "../../../outside_src\n"):
        put(pth, raw)
        assert hydrate._has_executable_pth_files(work) is True


def test_hydrate_editable_trust_invalidated_when_generated_module_deleted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    work, probe_calls = _fake_python_workspace(tmp_path), []
    gen = put(work / "src/gen_mod.py", "X = 1\n")
    put(work / ".venv/site-packages/editable.pth", f"{work / 'src'}\n")
    cfg = ProjectContract.model_validate({"hydration": {"mode": "auto", "python": {"package_import_name": "gen_mod"}}})
    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)
    def fake_run(argv: list[str], *, cwd: Path, **kw: object) -> subprocess.CompletedProcess[str]:
        if argv[0] == "fixture-uv":
            return subprocess.CompletedProcess(argv, 0, "", "")
        probe_calls.append(list(argv))
        rec = {"locations": [os.path.realpath(gen)], "error": None} if gen.exists() else {"locations": [], "error": "module not found"}
        out = hydrate._PROBE_MARKER + repr({"prefix": os.path.realpath(work / ".venv"), "packages": {"gen_mod": rec}})
        return subprocess.CompletedProcess(argv, 0, out + "\n", "")
    monkeypatch.setattr(hydrate, "_run_cmd", fake_run)
    args = dict(work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False, contract=cfg)
    cold = hydrate.hydrate_workspace(**args)
    warm = hydrate.hydrate_workspace(**args)
    assert cold.ok and cold.editable_probe_ran and warm.ok and not warm.editable_probe_ran and len(probe_calls) == 1
    gen.unlink()  # simulate `git clean -ffdx` at the same HEAD + .venv + .pth
    after_clean = hydrate.hydrate_workspace(**args)
    assert not after_clean.ok and after_clean.editable_probe_ran and len(probe_calls) == 2


def test_hydrate_editable_trust_invalidated_when_raw_alias_is_deleted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    work = _fake_python_workspace(tmp_path)
    package = work / "src" / "alias_pkg"
    package.mkdir(parents=True)
    put(package / "__init__.py", "VALUE = 1\n")
    alias = work / "alias_pkg"
    _directory_link(alias, package)

    def fake_run(argv: list[str], *, cwd: Path, **kw: object) -> subprocess.CompletedProcess[str]:
        rec = {
            "raw_locations": [os.path.abspath(alias)],
            "locations": [os.path.realpath(package)],
            "error": None,
        }
        out = hydrate._PROBE_MARKER + repr(
            {"prefix": os.path.realpath(work / ".venv"), "packages": {"alias_pkg": rec}}
        )
        return subprocess.CompletedProcess(argv, 0, out + "\n", "")

    monkeypatch.setattr(hydrate, "_run_cmd", fake_run)
    assert hydrate.verify_python_editable_root(work, "alias_pkg")[0] is True
    sources = hydrate._LAST_EDITABLE_PROBE_SOURCES.result["sources"]
    assert sources == [{"path": os.path.realpath(package), "raw_path": str(alias), "is_dir": True}]
    trust = {"editable_packages": ["alias_pkg"], "editable_verified_sources": sources}
    assert hydrate._editable_verified_sources_valid(work, "alias_pkg", trust) is True

    if os.name == "nt":
        os.rmdir(alias)
    else:
        alias.unlink()
    assert hydrate._editable_verified_sources_valid(work, "alias_pkg", trust) is False


def test_hydrate_local_stamp_stays_compact_while_hub_trust_keeps_full_link_maps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    work, cfg = _fake_python_workspace(tmp_path), ProjectContract()
    monkeypatch.setattr(hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache"))
    targets = {f".venv/site-packages/link_{i}": "C:/outside/" + "x" * 400 for i in range(80)}
    identities = {
        rel: {"target_realpath": target, "target_dev": 1, "target_ino": i, "target_is_dir": True}
        for i, (rel, target) in enumerate(targets.items())
    }
    hydrate._write_hydrate_stamp(
        work, cfg, editable_root_verified=True, env_reparse_info=(targets, identities),
    )

    stamp_path = work / ".venv/.oh-bros-hydrate.stamp"
    stamp = json.loads(stamp_path.read_text(encoding="utf-8"))
    assert stamp_path.stat().st_size < 65536
    assert hydrate._read_hydrate_stamp(work, cfg) is not None
    assert set(stamp).isdisjoint({"allowed_reparse", "allowed_reparse_targets", "allowed_reparse_target_identities"})
    trust = json.loads(hydrate._hydrate_trust_path(work).read_text(encoding="utf-8"))
    assert trust["allowed_reparse_targets"] == targets
    assert trust["allowed_reparse_target_identities"] == identities


def test_read_hydrate_stamp_rejects_oversized_stamp_file(tmp_path: Path) -> None:
    work, cfg = _fake_python_workspace(tmp_path), ProjectContract()
    hydrate._write_hydrate_stamp(work, cfg, editable_root_verified=True)
    assert hydrate._read_hydrate_stamp(work, cfg) is not None
    put(work / ".venv/.oh-bros-hydrate.stamp", json.dumps({**hydrate._hydrate_stamp_core_payload(work, cfg), "pad": "x" * 70000}))
    assert hydrate._read_hydrate_stamp(work, cfg) is None


def test_pool_cold_adoption_destroying_lock_and_interrupt_reclaim(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo, slot, bucket, base = _pool_repo_with_slot(tmp_path)
    put(slot / ".venv/keep.txt", "stale\n")
    assert worktree_pool._run_git(repo, ["worktree", "move", str(slot), str(cold := tmp_path / "cold")]).returncode == 0
    pool, seen, real_git = worktree_pool.WorktreePool(), [], worktree_pool._run_git
    pool.max_pool = 1
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    monkeypatch.setattr(worktree_pool, "_run_git", lambda c, a, timeout=30.0: (seen.append((pool._read_lock(pool._lock_path(bucket, Path(a[3]))) or {}).get("lease_mode")) if a[:2] == ["worktree", "move"] else None, real_git(c, a, timeout=timeout))[1])
    with monkeypatch.context() as m, pytest.raises(KeyboardInterrupt):
        m.setattr(worktree_pool.shutil, "rmtree", lambda *a, **kw: (_ for _ in ()).throw(KeyboardInterrupt()))
        pool.release(repo_root=repo, work_dir=cold, base_commit=base)
    adopted = next(p for p in bucket.iterdir() if p.is_dir() and p.name != worktree_pool._LOCKS_DIRNAME)
    lock = pool._lock_path(bucket, adopted)
    assert seen == ["destroying"] and (pool._read_lock(lock) or {}).get("lease_mode") == "destroy" and pool._claim_free_slot(bucket, None) == []
    pool._write_lock(lock, None, lease_mode="destroying")
    monkeypatch.setattr(worktree_pool, "pid_is_alive", lambda pid: False)
    assert pool._reclaim_pending_destroys(bucket, repo) == 1 and not adopted.exists() and not lock.exists()


def test_drain_cleanup_queue_isolates_repo_buckets_and_resolves_owner_when_unscoped(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(tmp_path / "wt"))
    paths, ledger = resolve_paths(), Ledger(tmp_path / "ledger.sqlite")
    (repo_a, sa0, _, _), (repo_b, sb0, _, base_b) = _pool_repo_with_slot(tmp_path / "a"), _pool_repo_with_slot(tmp_path / "b")
    ba, bb = worktree_pool._pool_bucket(repo_a, paths), worktree_pool._pool_bucket(repo_b, paths)
    oa, ob, qb, pool = ba / "slot-oa", bb / "slot-ob", bb / "slot-qb", worktree_pool.WorktreePool(ledger, paths)
    for r, args, bkt, sl in ((repo_a, ["worktree", "move", str(sa0), str(oa)], ba, oa), (repo_b, ["worktree", "move", str(sb0), str(qb)], bb, qb), (repo_b, ["worktree", "add", "--detach", str(ob), base_b], bb, ob)):
        bkt.mkdir(parents=True, exist_ok=True)
        assert worktree_pool._run_git(r, args).returncode == 0
        pool._write_lock(pool._lock_path(bkt, sl), None, lease_mode="destroy")
    ledger.enqueue_cleanup(str(qb), "git_worktree")
    assert pool.drain_cleanup_queue(repo_a) == 1 and not oa.exists() and ob.exists() and qb.exists() and [Path(i["path"]) for i in ledger.list_cleanup_queue()] == [qb]
    assert pool.drain_cleanup_queue(None) == 2 and not ob.exists() and not qb.exists() and ledger.list_cleanup_queue() == []
    assert all(n not in worktree_pool._run_git(repo_b, ["worktree", "list", "--porcelain"]).stdout for n in ("slot-ob", "slot-qb"))


def test_drain_cleanup_queue_isolates_sqlite_mutex_errors_and_retries(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo, bucket, ledger = put(tmp_path / "repo/.keep", b"").parent, tmp_path / "bucket", Ledger(tmp_path / "ledger.sqlite")
    orphan, queued = put(bucket / "slot-o/x", "1").parent, put(bucket / "slot-q/x", "2").parent
    pool, seen, real_rm = worktree_pool.WorktreePool(ledger), [], worktree_pool.remove_entry
    monkeypatch.setattr(worktree_pool, "_pool_bucket", lambda *a, **kw: bucket)
    for sl in (orphan, queued):
        pool._write_lock(pool._lock_path(bucket, sl), None, lease_mode="destroy")
    ledger.enqueue_cleanup(str(queued), "git_worktree")
    with monkeypatch.context() as m:
        m.setattr(pool, "_bucket_mutex", lambda _b: (_ for _ in ()).throw(worktree_pool.sqlite3.OperationalError("locked")))
        assert pool.drain_cleanup_queue(repo) == 0 and orphan.exists() and queued.exists() and len(ledger.list_cleanup_queue()) == 1
    monkeypatch.setattr(worktree_pool, "remove_entry", lambda p: (seen.append((pool._read_lock(pool._lock_path(bucket, queued)) or {}).get("lease_mode")) if p == queued else None, real_rm(p)))
    assert pool.drain_cleanup_queue(repo) == 2 and seen == ["destroying"] and not orphan.exists() and not queued.exists() and ledger.list_cleanup_queue() == []


def test_hydrate_entry_signature_mode_bits_and_posix_exec_check(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    h1, h2 = hashlib.sha256(), hashlib.sha256()
    for h, mode in ((h1, 0o755), (h2, 0o644)):
        hydrate._entry_signature(h, "bin/python", SimpleNamespace(st_mode=hydrate.stat.S_IFREG | mode, st_size=12))  # type: ignore[arg-type]
    assert h1.digest() != h2.digest()
    monkeypatch.setattr(hydrate, "IS_WINDOWS", False)
    work, calls = _fake_python_workspace(tmp_path), []
    for obj, attr, fn in ((hydrate, "resolve_paths", lambda: SimpleNamespace(cache_dir=tmp_path / "cache")), (hydrate.shutil, "which", lambda n: "uv" if n == "uv" else None), (hydrate, "_run_cmd", lambda argv, *, cwd, **kw: subprocess.CompletedProcess(argv, 0, "", "")), (hydrate, "verify_python_editable_root", lambda w, *a, **kw: (calls.append(w), (True, "ok"))[1]), (hydrate.os, "access", lambda p, m: True)):
        monkeypatch.setattr(obj, attr, fn)
    args = dict(work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False, contract=ProjectContract())
    assert hydrate.hydrate_workspace(**args).ok and hydrate.hydrate_workspace(**args).steps_run[0] == "uv_sync:warm_hit" and calls == [work]
    monkeypatch.setattr(hydrate.os, "access", lambda p, m: m != os.X_OK)
    assert (warm := hydrate.hydrate_workspace(**args)).ok and warm.steps_run[0] == "uv_sync:warm_hit" and warm.editable_probe_ran and calls == [work, work]
