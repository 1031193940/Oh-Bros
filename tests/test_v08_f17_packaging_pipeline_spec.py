"""F17 packaging pipeline: CI DAG, SHA-256 handoff, and fail-closed dist verification."""

from __future__ import annotations

import hashlib
import json
import os
import runpy
import shutil
import subprocess
import sys
import sysconfig
import tarfile
import zipfile
from io import BytesIO
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "verify_release_bundle.py"
CI_PATH = ROOT / ".github" / "workflows" / "ci.yml"
THREE_OS = ["ubuntu-latest", "windows-latest", "macos-latest"]
DASHBOARD_BYTES = b"<!doctype html><title>canonical-dashboard</title>\n"
STALE_BYTES = b"<!doctype html><title>stale-dashboard</title>\n"


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _run_script(*args: str, cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        cwd=str(cwd or ROOT),
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )


def _load_ci() -> dict:
    payload = yaml.safe_load(CI_PATH.read_text(encoding="utf-8"))
    assert isinstance(payload, dict)
    return payload


def _job_blob(job: dict) -> str:
    return json.dumps(job, sort_keys=True)


def _needs(job: dict) -> list[str]:
    needs = job.get("needs", [])
    if isinstance(needs, str):
        return [needs]
    return list(needs)


def _write_manifest(html: Path, out: Path, sha: str = "abc123") -> dict:
    completed = _run_script(
        "manifest",
        "--html",
        str(html),
        "--sha",
        sha,
        "--job",
        "frontend-ubuntu-latest",
        "--out",
        str(out),
    )
    assert completed.returncode == 0, completed.stderr
    return json.loads(out.read_text(encoding="utf-8"))


def _write_wheel(path: Path, members: list[tuple[str, bytes]]) -> None:
    with zipfile.ZipFile(path, "w") as archive:
        for name, data in members:
            archive.writestr(name, data)


def _write_sdist(path: Path, html: bytes, member: str = "oh_bros-0.8.0/src/oh_bros/assets/ui/dashboard.html") -> None:
    info = tarfile.TarInfo(name=member)
    info.size = len(html)
    with tarfile.open(path, "w:gz") as archive:
        archive.addfile(info, fileobj=BytesIO(html))


def test_release_verifier_requires_all_installed_skills():
    from oh_bros.setup_cmd import PLUGIN_SKILL_NAMES

    verifier = runpy.run_path(str(SCRIPT))
    assert set(verifier["PLUGIN_SKILL_NAMES"]) == set(PLUGIN_SKILL_NAMES)
    for skill in PLUGIN_SKILL_NAMES:
        relative = f"skills/{skill}/SKILL.md"
        assert relative in verifier["PLUGIN_REQUIRED_RELS"]
        assert f"assets/plugin/{relative}" in verifier["PACKAGE_REQUIRED_RELS"]


def test_ci_workflow_linear_three_platform_dag():
    workflow = _load_ci()
    jobs = workflow["jobs"]
    assert set(jobs) >= {"frontend", "test", "package", "wheel-lifecycle"}

    for name in ("frontend", "test", "wheel-lifecycle"):
        assert jobs[name]["strategy"]["matrix"]["os"] == THREE_OS
        assert jobs[name]["strategy"]["fail-fast"] is False
    for name, job in jobs.items():
        if name != "package":
            assert "uv build" not in _job_blob(job)

    assert "frontend" in _needs(jobs["package"])
    assert "test" in _needs(jobs["package"])
    assert "package" in _needs(jobs["wheel-lifecycle"])
    assert jobs["package"]["runs-on"] == "ubuntu-latest"

    test_blob = _job_blob(jobs["test"])
    assert "uv sync --frozen --all-extras" in test_blob
    assert "uv run --frozen --all-extras ruff check src tests scripts" in test_blob
    assert "mypy src/oh_bros" in test_blob
    assert "pytest -q" in test_blob

    frontend_blob = _job_blob(jobs["frontend"])
    package_blob = _job_blob(jobs["package"])
    lifecycle_blob = _job_blob(jobs["wheel-lifecycle"])
    for blob in (frontend_blob, package_blob, lifecycle_blob):
        assert "verify_release_bundle.py" in blob
    assert "manifest" in frontend_blob
    assert "dashboard-bundle" in frontend_blob
    uploads = {step["with"]["name"]: step for step in jobs["frontend"]["steps"]
               if "upload-artifact" in step.get("uses", "")}
    per_os = uploads["dashboard-manifest-${{ matrix.os }}"]
    assert "if" not in per_os
    assert per_os["with"]["path"] == "dashboard-manifest.json"
    assert uploads["dashboard-bundle"]["if"] == "matrix.os == 'ubuntu-latest'"
    download = next(step["with"] for step in jobs["package"]["steps"] if "download-artifact" in step.get("uses", ""))
    assert download["name"] == "dashboard-bundle"
    # A second src/ tree under the checkout would also ship in the sdist.
    assert download["path"].startswith("${{ runner.temp }}/")
    assert "verify-input" in package_blob
    assert "uv build" in package_blob
    assert "verify-dist" in package_blob
    assert "dist-bundle" in package_blob
    assert "github.sha" in package_blob
    assert "git archive d03e1cda1b62f46d137fcbb2bd2eba22ed22d0e4" in package_blob
    assert package_blob.count("uv build --wheel") == 1
    assert "--baseline-wheel baseline/oh_bros-0.7.0-py3-none-any.whl" in package_blob
    bundle = next(step["with"] for step in jobs["package"]["steps"] if "upload-artifact" in step.get("uses", ""))
    assert "baseline/*.whl" in bundle["path"].splitlines()
    assert "dist-bundle" in lifecycle_blob
    assert "verify-lifecycle" in lifecycle_blob
    assert "download-artifact" in lifecycle_blob
    assert "--baseline-wheel dist-bundle/baseline/*.whl" in lifecycle_blob
    assert "continue-on-error" not in lifecycle_blob


def test_manifest_and_verify_input_positive_replace(tmp_path: Path):
    html = tmp_path / "dashboard.html"
    html.write_bytes(DASHBOARD_BYTES)
    manifest_path = tmp_path / "dashboard-manifest.json"
    manifest = _write_manifest(html, manifest_path, sha="deadbeef")
    assert manifest["sha256"] == _sha256(DASHBOARD_BYTES)
    assert manifest["size_bytes"] == len(DASHBOARD_BYTES)
    assert manifest["source_commit"] == "deadbeef"
    assert manifest["job_id"] == "frontend-ubuntu-latest"
    assert manifest["rel_path"]

    target = tmp_path / "pkg" / "dashboard.html"
    target.parent.mkdir()
    target.write_bytes(STALE_BYTES)
    completed = _run_script(
        "verify-input",
        "--artifact-html",
        str(html),
        "--manifest",
        str(manifest_path),
        "--target",
        str(target),
        "--expected-commit",
        "deadbeef",
    )
    assert completed.returncode == 0, completed.stderr
    assert target.read_bytes() == DASHBOARD_BYTES
    assert _sha256(target.read_bytes()) == manifest["sha256"]


def test_verify_input_rejects_stale_html_hash(tmp_path: Path):
    html = tmp_path / "dashboard.html"
    html.write_bytes(DASHBOARD_BYTES)
    manifest_path = tmp_path / "dashboard-manifest.json"
    _write_manifest(html, manifest_path)
    html.write_bytes(STALE_BYTES)
    target = tmp_path / "target.html"
    target.write_bytes(b"keep-me")
    completed = _run_script(
        "verify-input",
        "--artifact-html",
        str(html),
        "--manifest",
        str(manifest_path),
        "--target",
        str(target),
    )
    assert completed.returncode != 0
    assert "SHA-256 mismatch" in completed.stderr
    assert target.read_bytes() == b"keep-me"


def test_verify_input_rejects_source_commit_mismatch(tmp_path: Path):
    html = tmp_path / "dashboard.html"
    html.write_bytes(DASHBOARD_BYTES)
    manifest_path = tmp_path / "dashboard-manifest.json"
    _write_manifest(html, manifest_path, sha="commit-a")
    target = tmp_path / "target.html"
    completed = _run_script(
        "verify-input",
        "--artifact-html",
        str(html),
        "--manifest",
        str(manifest_path),
        "--target",
        str(target),
        "--expected-commit",
        "commit-b",
    )
    assert completed.returncode != 0
    assert "source commit mismatch" in completed.stderr
    assert not target.exists()


def test_verify_input_fails_closed_when_artifact_or_manifest_missing(tmp_path: Path):
    html = tmp_path / "dashboard.html"
    html.write_bytes(DASHBOARD_BYTES)
    manifest_path = tmp_path / "dashboard-manifest.json"
    _write_manifest(html, manifest_path)
    missing_html = _run_script(
        "verify-input",
        "--artifact-html",
        str(tmp_path / "missing.html"),
        "--manifest",
        str(manifest_path),
        "--target",
        str(tmp_path / "target.html"),
    )
    missing_manifest = _run_script(
        "verify-input",
        "--artifact-html",
        str(html),
        "--manifest",
        str(tmp_path / "missing.json"),
        "--target",
        str(tmp_path / "target.html"),
    )
    assert missing_html.returncode != 0
    assert missing_manifest.returncode != 0


def _canonical_dist(tmp_path: Path, html: bytes = DASHBOARD_BYTES) -> tuple[Path, Path, Path]:
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    html_path = tmp_path / "dashboard.html"
    html_path.write_bytes(html)
    manifest_path = tmp_path / "dashboard-manifest.json"
    _write_manifest(html_path, manifest_path)
    _write_wheel(
        dist_dir / "oh_bros-0.8.0-py3-none-any.whl",
        [("oh_bros/assets/ui/dashboard.html", html), ("oh_bros/__init__.py", b"")],
    )
    _write_sdist(dist_dir / "oh_bros-0.8.0.tar.gz", html)
    return dist_dir, manifest_path, html_path


def test_verify_dist_accepts_matching_wheel_and_sdist(tmp_path: Path):
    dist_dir, manifest_path, _html = _canonical_dist(tmp_path)
    out = tmp_path / "dist-manifest.json"
    completed = _run_script(
        "verify-dist",
        "--dist-dir",
        str(dist_dir),
        "--manifest",
        str(manifest_path),
        "--out",
        str(out),
    )
    assert completed.returncode == 0, completed.stderr
    payload = json.loads(out.read_text(encoding="utf-8"))
    assert payload["wheel_filename"] == "oh_bros-0.8.0-py3-none-any.whl"
    assert payload["sdist_filename"] == "oh_bros-0.8.0.tar.gz"
    assert payload["dashboard_sha256"] == _sha256(DASHBOARD_BYTES)
    assert payload["wheel_sha256"] == _sha256((dist_dir / payload["wheel_filename"]).read_bytes())
    assert payload["sdist_sha256"] == _sha256((dist_dir / payload["sdist_filename"]).read_bytes())


@pytest.mark.parametrize("stale", ["wheel", "sdist"])
def test_verify_dist_rejects_stale_dashboard(tmp_path: Path, stale: str):
    dist_dir, manifest_path, _html = _canonical_dist(tmp_path)
    if stale == "sdist":
        _write_sdist(dist_dir / "oh_bros-0.8.0.tar.gz", STALE_BYTES)
    else:
        _write_wheel(dist_dir / "oh_bros-0.8.0-py3-none-any.whl", [("oh_bros/assets/ui/dashboard.html", STALE_BYTES)])
    completed = _run_script(
        "verify-dist",
        "--dist-dir",
        str(dist_dir),
        "--manifest",
        str(manifest_path),
        "--out",
        str(tmp_path / "dist-manifest.json"),
    )
    assert completed.returncode != 0
    assert f"{stale} dashboard SHA-256 mismatch" in completed.stderr
    assert not (tmp_path / "dist-manifest.json").exists()


def test_verify_dist_rejects_missing_dashboard_wheel(tmp_path: Path):
    dist_dir, manifest_path, _html = _canonical_dist(tmp_path)
    _write_wheel(
        dist_dir / "oh_bros-0.8.0-py3-none-any.whl",
        [("oh_bros/__init__.py", b"")],
    )
    completed = _run_script(
        "verify-dist",
        "--dist-dir",
        str(dist_dir),
        "--manifest",
        str(manifest_path),
        "--out",
        str(tmp_path / "dist-manifest.json"),
    )
    assert completed.returncode != 0
    assert "exactly one" in completed.stderr


def test_verify_dist_rejects_duplicate_dashboard_wheel(tmp_path: Path):
    dist_dir, manifest_path, _html = _canonical_dist(tmp_path)
    wheel = dist_dir / "oh_bros-0.8.0-py3-none-any.whl"
    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr("oh_bros/assets/ui/dashboard.html", DASHBOARD_BYTES)
        archive.writestr("oh_bros/assets/ui/dashboard.html", DASHBOARD_BYTES)
    completed = _run_script(
        "verify-dist",
        "--dist-dir",
        str(dist_dir),
        "--manifest",
        str(manifest_path),
        "--out",
        str(tmp_path / "dist-manifest.json"),
    )
    assert completed.returncode != 0
    assert "exactly one" in completed.stderr


@pytest.mark.parametrize("missing", ["wheel", "sdist"])
def test_verify_dist_fails_closed_when_artifact_missing(tmp_path: Path, missing: str):
    dist_dir, manifest_path, _html = _canonical_dist(tmp_path)
    if missing == "wheel":
        (dist_dir / "oh_bros-0.8.0-py3-none-any.whl").unlink()
    else:
        (dist_dir / "oh_bros-0.8.0.tar.gz").unlink()
    completed = _run_script(
        "verify-dist",
        "--dist-dir",
        str(dist_dir),
        "--manifest",
        str(manifest_path),
        "--out",
        str(tmp_path / "dist-manifest.json"),
    )
    assert completed.returncode != 0


def _offline_wheel(path: Path, version: str, dashboard: bytes) -> None:
    """Exercise the real CLI offline, reusing the test interpreter's installed dependencies."""
    info = f"oh_bros-{version}.dist-info"
    src = ROOT / "src"
    package = src / "oh_bros"
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for file in package.rglob("*"):
            if file.is_file() and "__pycache__" not in file.parts:
                rel = file.relative_to(src).as_posix()
                if rel != "oh_bros/assets/ui/dashboard.html":
                    archive.write(file, rel)
        archive.writestr("oh_bros/assets/ui/dashboard.html", dashboard)
        archive.writestr("test_dependencies.pth", sysconfig.get_path("purelib") + "\n")
        # Setup and doctor should not probe agents installed on the developer's machine.
        archive.writestr("fixture_cli.py", "from unittest.mock import patch\nfrom oh_bros.cli import main as cli\n"
                         "def main():\n    with patch('oh_bros.setup_cmd.DiscoveryEngine.discover', return_value=[]):\n"
                         "        return cli()\n")
        archive.writestr(f"{info}/METADATA", f"Metadata-Version: 2.1\nName: oh-bros\nVersion: {version}\n")
        archive.writestr(f"{info}/WHEEL", "Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n")
        archive.writestr(f"{info}/entry_points.txt", "[console_scripts]\noh-bros=fixture_cli:main\n"
                                                     "oh-bros-mcp=oh_bros.mcp_server:main\n")
        record = f"{info}/RECORD"
        archive.writestr(record, "".join(f"{name},,\n" for name in [*archive.namelist(), record]))


def test_relative_wheels_install_upgrade_and_uninstall(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    # Stage the verifier like a CI checkout, separate from the venv and both installed packages.
    script = Path("checkout/scripts/verify_release_bundle.py")
    script.parent.mkdir(parents=True)
    shutil.copyfile(SCRIPT, script)
    dist, manifest, _ = _canonical_dist(tmp_path)
    candidate = next(dist.glob("*.whl")).relative_to(tmp_path)
    baseline = Path("baseline/oh_bros-0.7.0-py3-none-any.whl")
    baseline.parent.mkdir()
    _offline_wheel(baseline, "0.7.0", STALE_BYTES)
    _offline_wheel(candidate, "0.8.0", DASHBOARD_BYTES)
    verified = _run_script("verify-dist", "--dist-dir", "dist", "--manifest", manifest.name,
                           "--baseline-wheel", str(baseline), "--out", "dist-manifest.json", cwd=tmp_path)
    assert verified.returncode == 0, verified.stderr
    payload = json.loads(Path("dist-manifest.json").read_text(encoding="utf-8"))
    assert payload["baseline_wheel"] == baseline.name
    assert payload["baseline_sha256"] == _sha256(baseline.read_bytes())

    monkeypatch.setenv("PIP_CONFIG_FILE", os.devnull)
    monkeypatch.setenv("PIP_NO_INDEX", "1")
    monkeypatch.setenv("PIP_DISABLE_PIP_VERSION_CHECK", "1")
    result = subprocess.run(
        [sys.executable, str(script), "verify-lifecycle", "--wheel", str(candidate),
         "--dist-manifest", "dist-manifest.json", "--baseline-wheel", str(baseline)],
        cwd=tmp_path, capture_output=True, text=True, encoding="utf-8", errors="replace",
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("fault", ["argument", "file", "filename", "missing_hash", "wrong_hash"])
def test_lifecycle_rejects_unverified_baseline(tmp_path: Path, fault: str):
    candidate = tmp_path / "candidate.whl"
    candidate.write_bytes(b"candidate")
    baseline = tmp_path / "baseline.whl"
    baseline.write_bytes(b"baseline")
    payload = {"wheel_sha256": _sha256(candidate.read_bytes()), "dashboard_sha256": _sha256(DASHBOARD_BYTES),
               "baseline_wheel": baseline.name, "baseline_sha256": _sha256(baseline.read_bytes())}
    if fault == "file":
        baseline.unlink()
    elif fault == "filename":
        payload["baseline_wheel"] = "other.whl"
    elif fault == "missing_hash":
        del payload["baseline_sha256"]
    elif fault == "wrong_hash":
        baseline.write_bytes(b"modified after packaging")
    manifest = tmp_path / "dist-manifest.json"
    manifest.write_text(json.dumps(payload), encoding="utf-8")
    args = [] if fault == "argument" else ["--baseline-wheel", baseline.name]
    result = _run_script("verify-lifecycle", "--wheel", candidate.name, "--dist-manifest", manifest.name,
                         *args, cwd=tmp_path)
    assert result.returncode != 0
    assert "baseline" in result.stderr


@pytest.mark.parametrize("fault", ["duplicate_hook", "stale_hook", "stale_mcp"])
def test_rejects_damaged_managed_config(tmp_path: Path, fault: str):
    from oh_bros.setup_cmd import _copy_plugin_assets

    verifier = runpy.run_path(str(SCRIPT))
    venv = tmp_path / "active venv"
    python = verifier["_venv_python"](venv)
    python.parent.mkdir(parents=True)
    python.touch()
    mcp = python.with_name("oh-bros-mcp" + python.suffix)
    mcp.touch()
    plugin = tmp_path / ".agents" / "plugins" / "oh-bros"
    _copy_plugin_assets(plugin, mcp_cmd=str(mcp), mcp_args=[], cli_path=str(verifier["_venv_cli"](venv)),
                        py_exe=str(python), anchor_root=tmp_path)
    validate = verifier["_assert_project_plugin"]
    validate(tmp_path, venv)
    path = plugin / ("mcp_config.json" if fault == "stale_mcp" else "hooks.json")
    config = json.loads(path.read_text(encoding="utf-8"))
    if fault == "stale_mcp":
        config["mcpServers"]["oh-bros"]["command"] = str(tmp_path / "old" / mcp.name)
    else:
        hooks = config["oh-bros-lifecycle"]["PreToolUse"][0]["hooks"]
        if fault == "duplicate_hook":
            hooks.append(hooks[0].copy())
        else:
            hooks[0]["command"] = hooks[0]["command"].replace(str(python), str(tmp_path / "old" / python.name))
    path.write_text(json.dumps(config), encoding="utf-8")
    with pytest.raises(verifier["VerifyError"], match="managed"):
        validate(tmp_path, venv)
