"""F17 packaging pipeline: CI DAG, SHA-256 handoff, and fail-closed dist verification."""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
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


def test_ci_workflow_linear_three_platform_dag():
    workflow = _load_ci()
    jobs = workflow["jobs"]
    assert set(jobs) >= {"frontend", "test", "package", "wheel-lifecycle"}

    for name in ("frontend", "test", "wheel-lifecycle"):
        assert jobs[name]["strategy"]["matrix"]["os"] == THREE_OS
        assert jobs[name]["strategy"]["fail-fast"] is False

    assert "frontend" in _needs(jobs["package"])
    assert "test" in _needs(jobs["package"])
    assert "package" in _needs(jobs["wheel-lifecycle"])
    assert jobs["package"]["runs-on"] == "ubuntu-latest"

    test_blob = _job_blob(jobs["test"])
    assert "uv build" not in test_blob
    assert "uv sync --frozen --all-extras" in test_blob
    assert "ruff check src tests" in test_blob
    assert "mypy src/oh_bros" in test_blob
    assert "pytest -q" in test_blob

    frontend_blob = _job_blob(jobs["frontend"])
    package_blob = _job_blob(jobs["package"])
    lifecycle_blob = _job_blob(jobs["wheel-lifecycle"])
    for blob in (frontend_blob, package_blob, lifecycle_blob):
        assert "verify_release_bundle.py" in blob
    assert "manifest" in frontend_blob
    assert "dashboard-bundle" in frontend_blob
    assert "upload-artifact" in frontend_blob
    assert "ubuntu-latest" in frontend_blob
    assert "dashboard-bundle" in package_blob
    assert "download-artifact" in package_blob
    assert "verify-input" in package_blob
    assert "uv build" in package_blob
    assert "verify-dist" in package_blob
    assert "dist-bundle" in package_blob
    assert "github.sha" in package_blob
    assert "dist-bundle" in lifecycle_blob
    assert "verify-lifecycle" in lifecycle_blob
    assert "download-artifact" in lifecycle_blob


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


def test_verify_dist_rejects_stale_html_wheel(tmp_path: Path):
    dist_dir, manifest_path, _html = _canonical_dist(tmp_path)
    _write_wheel(
        dist_dir / "oh_bros-0.8.0-py3-none-any.whl",
        [("oh_bros/assets/ui/dashboard.html", STALE_BYTES)],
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
    assert "SHA-256 mismatch" in completed.stderr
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
