#!/usr/bin/env python3
"""Stdlib-only release bundle SHA-256 and lifecycle verifier for F17 packaging."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from pathlib import Path

DASHBOARD_WHEEL_PATH = "oh_bros/assets/ui/dashboard.html"
DASHBOARD_SDIST_SUFFIX = "src/oh_bros/assets/ui/dashboard.html"
PLUGIN_SKILL_NAMES = (
    "bros-orchestrate",
    "bros-review",
    "bros-why",
    "bros-how",
    "bros-arena",
    "bros-forge",
    "bros-interrogate",
    "bros-bugfix",
    "bros-crucible",
)
PLUGIN_GUIDANCE_RELS = (
    "rules/AGENTS.md",
    *(f"skills/{name}/SKILL.md" for name in PLUGIN_SKILL_NAMES),
)
PLUGIN_REQUIRED_RELS = (
    "plugin.json",
    "hook_shim.py",
    "hooks.json",
    *PLUGIN_GUIDANCE_RELS,
)
PACKAGE_REQUIRED_RELS = (
    "assets/ui/dashboard.html",
    "assets/plugin/plugin.json",
    "assets/plugin/hook_shim.py",
    *(f"assets/plugin/{rel}" for rel in PLUGIN_GUIDANCE_RELS),
)


class VerifyError(RuntimeError):
    """Fail-closed verification error."""


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _read_json(path: Path) -> dict:
    if not path.is_file():
        raise VerifyError(f"missing JSON file: {path}")
    def unique_keys(pairs: list[tuple[str, object]]) -> dict:
        result = {}
        for key, value in pairs:
            if key in result:
                raise VerifyError(f"duplicate key {key!r} in {path}")
            result[key] = value
        return result

    try:
        payload = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_keys)
    except (OSError, json.JSONDecodeError) as exc:
        raise VerifyError(f"unreadable JSON file {path}: {exc}") from exc
    if not isinstance(payload, dict):
        raise VerifyError(f"JSON file {path} must contain an object")
    return payload


def _write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _require_file(path: Path, label: str) -> Path:
    if not path.is_file():
        raise VerifyError(f"missing {label}: {path}")
    return path


def _posix(name: str) -> str:
    value = name.replace("\\", "/")
    while value.startswith("./"):
        value = value[2:]
    return value


def cmd_manifest(html: Path, sha: str, job: str, out: Path) -> None:
    html = _require_file(html, "dashboard HTML")
    data = html.read_bytes()
    payload = {
        "sha256": _sha256_bytes(data),
        "size_bytes": len(data),
        "source_commit": sha,
        "job_id": job,
        "rel_path": html.as_posix(),
    }
    _write_json(out, payload)


def _atomic_replace(target: Path, data: bytes) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".dashboard.", suffix=".tmp", dir=str(target.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def cmd_verify_input(
    artifact_html: Path,
    manifest_path: Path,
    target: Path,
    expected_commit: str | None,
) -> None:
    artifact_html = _require_file(artifact_html, "artifact HTML")
    manifest = _read_json(manifest_path)
    expected_sha = manifest.get("sha256")
    if not isinstance(expected_sha, str) or len(expected_sha) != 64:
        raise VerifyError("manifest sha256 is missing or invalid")
    source_commit = manifest.get("source_commit")
    if expected_commit is not None and source_commit != expected_commit:
        raise VerifyError(
            f"source commit mismatch: manifest={source_commit!r} expected={expected_commit!r}"
        )
    data = artifact_html.read_bytes()
    actual_sha = _sha256_bytes(data)
    if actual_sha != expected_sha:
        raise VerifyError(
            f"artifact SHA-256 mismatch: artifact={actual_sha} manifest={expected_sha}"
        )
    size_bytes = manifest.get("size_bytes")
    if isinstance(size_bytes, int) and size_bytes != len(data):
        raise VerifyError(
            f"artifact size mismatch: artifact={len(data)} manifest={size_bytes}"
        )
    _atomic_replace(target, data)
    target_sha = _sha256_file(_require_file(target, "replaced target HTML"))
    if target_sha != expected_sha:
        raise VerifyError(
            f"target SHA-256 mismatch after replace: target={target_sha} manifest={expected_sha}"
        )


def _single_dist_file(dist_dir: Path, pattern: str, label: str) -> Path:
    matches = sorted(path for path in dist_dir.glob(pattern) if path.is_file())
    if len(matches) != 1:
        raise VerifyError(f"expected exactly one {label} in {dist_dir}, found {matches}")
    return matches[0]


def _wheel_dashboard_bytes(wheel: Path) -> bytes:
    try:
        with zipfile.ZipFile(wheel) as archive:
            names = [_posix(name) for name in archive.namelist()]
            matches = [name for name in names if name == DASHBOARD_WHEEL_PATH]
            if len(matches) != 1:
                raise VerifyError(
                    f"wheel {wheel.name} must contain exactly one {DASHBOARD_WHEEL_PATH}, "
                    f"found {len(matches)}"
                )
            # ZipFile.read uses the original member name; recover it from namelist order.
            original = archive.namelist()[names.index(DASHBOARD_WHEEL_PATH)]
            return archive.read(original)
    except zipfile.BadZipFile as exc:
        raise VerifyError(f"invalid wheel archive {wheel}: {exc}") from exc


def _sdist_dashboard_bytes(sdist: Path) -> bytes:
    try:
        with tarfile.open(sdist, "r:gz") as archive:
            members = [
                member
                for member in archive.getmembers()
                if member.isfile() and _posix(member.name).endswith(DASHBOARD_SDIST_SUFFIX)
            ]
            if len(members) != 1:
                raise VerifyError(
                    f"sdist {sdist.name} must contain exactly one {DASHBOARD_SDIST_SUFFIX}, "
                    f"found {len(members)}"
                )
            extracted = archive.extractfile(members[0])
            if extracted is None:
                raise VerifyError(f"unable to read {members[0].name} from {sdist.name}")
            return extracted.read()
    except tarfile.TarError as exc:
        raise VerifyError(f"invalid sdist archive {sdist}: {exc}") from exc


def cmd_verify_dist(dist_dir: Path, manifest_path: Path, out: Path, baseline_wheel: Path | None = None) -> None:
    if not dist_dir.is_dir():
        raise VerifyError(f"missing dist dir: {dist_dir}")
    manifest = _read_json(manifest_path)
    expected_sha = manifest.get("sha256")
    if not isinstance(expected_sha, str) or len(expected_sha) != 64:
        raise VerifyError("manifest sha256 is missing or invalid")
    wheel = _single_dist_file(dist_dir, "*.whl", "wheel")
    sdist = _single_dist_file(dist_dir, "*.tar.gz", "sdist")
    wheel_html = _wheel_dashboard_bytes(wheel)
    sdist_html = _sdist_dashboard_bytes(sdist)
    wheel_sha = _sha256_bytes(wheel_html)
    sdist_sha = _sha256_bytes(sdist_html)
    if wheel_sha != expected_sha:
        raise VerifyError(
            f"wheel dashboard SHA-256 mismatch: wheel={wheel_sha} manifest={expected_sha}"
        )
    if sdist_sha != expected_sha:
        raise VerifyError(
            f"sdist dashboard SHA-256 mismatch: sdist={sdist_sha} manifest={expected_sha}"
        )
    payload = {
        "wheel_filename": wheel.name,
        "wheel_sha256": _sha256_file(wheel),
        "sdist_filename": sdist.name,
        "sdist_sha256": _sha256_file(sdist),
        "dashboard_sha256": expected_sha,
    }
    if baseline_wheel is not None:
        _require_file(baseline_wheel, "baseline wheel")
        payload["baseline_wheel"] = baseline_wheel.name
        payload["baseline_sha256"] = _sha256_file(baseline_wheel)
    _write_json(out, payload)


def _venv_python(venv: Path) -> Path:
    if os.name == "nt":
        return venv / "Scripts" / "python.exe"
    return venv / "bin" / "python"


def _venv_cli(venv: Path) -> Path:
    if os.name == "nt":
        return venv / "Scripts" / "oh-bros.exe"
    return venv / "bin" / "oh-bros"


def _run(
    args: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    completed = subprocess.run(
        args,
        cwd=str(cwd),
        env=env,
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if check and completed.returncode != 0:
        raise VerifyError(
            f"command failed ({completed.returncode}): {args}\n"
            f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
        )
    return completed


def _isolated_env(base: dict[str, str], data_dir: Path, config_dir: Path, cache_dir: Path) -> dict[str, str]:
    env = base.copy()
    env.pop("PYTHONPATH", None)
    env["PYTHONNOUSERSITE"] = "1"
    env["OH_BROS_DATA_DIR"] = str(data_dir)
    env["OH_BROS_CONFIG_DIR"] = str(config_dir)
    env["OH_BROS_CACHE_DIR"] = str(cache_dir)
    env["OH_BROS_WORKTREE_ROOT"] = str(cache_dir / "wt")
    env["OH_BROS_GLOBAL_PLUGIN_DIR"] = str(config_dir / "global-plugin")
    return env


def _create_venv(venv: Path, cwd: Path, env: dict[str, str]) -> Path:
    _run([sys.executable, "-m", "venv", str(venv)], cwd=cwd, env=env)
    python = _venv_python(venv)
    if not python.is_file():
        raise VerifyError(f"venv python missing: {python}")
    _run([str(python), "-m", "pip", "install", "--upgrade", "pip"], cwd=cwd, env=env)
    return python


def _install_wheel(python: Path, wheel: Path, cwd: Path, env: dict[str, str], *, upgrade: bool = False) -> None:
    args = [str(python), "-m", "pip", "install"]
    if upgrade:
        args.append("--upgrade")
    args.append(str(wheel))
    _run(args, cwd=cwd, env=env)


def _assert_installed_identity(
    python: Path, venv: Path, expected_sha: str, cwd: Path, env: dict[str, str]
) -> dict[str, str]:
    """Validate the wheel installation and snapshot its guidance before setup."""
    probe = (
        "import hashlib, json, pathlib, oh_bros\n"
        "root = pathlib.Path(oh_bros.__file__).resolve()\n"
        "pkg = root.parent\n"
        "html = pkg / 'assets' / 'ui' / 'dashboard.html'\n"
        "payload = {\n"
        "    'file': str(root),\n"
        "    'sha256': hashlib.sha256(html.read_bytes()).hexdigest(),\n"
        "    'missing': [rel for rel in "
        + json.dumps(list(PACKAGE_REQUIRED_RELS))
        + " if not (pkg / rel).is_file()],\n"
        "}\n"
        "print(json.dumps(payload))\n"
    )
    completed = _run([str(python), "-c", probe], cwd=cwd, env=env)
    payload = json.loads(completed.stdout.strip().splitlines()[-1])
    installed = Path(payload["file"]).resolve()
    venv_root = venv.resolve()
    if venv_root not in installed.parents:
        raise VerifyError(f"installed oh_bros is outside the venv: {installed}")
    source_tree = Path(__file__).resolve().parents[1] / "src"
    if source_tree.exists() and source_tree.resolve() in installed.parents:
        raise VerifyError(f"installed oh_bros resolved to the source tree: {installed}")
    if payload["sha256"] != expected_sha:
        raise VerifyError(
            f"installed dashboard SHA-256 mismatch: installed={payload['sha256']} expected={expected_sha}"
        )
    if payload["missing"]:
        raise VerifyError(f"installed package missing bundled assets: {payload['missing']}")
    assets = installed.parent / "assets" / "plugin"
    return {rel: _sha256_file(assets / rel) for rel in PLUGIN_GUIDANCE_RELS}


def _assert_plugin_skill_hashes(plugin_dir: Path, expected: dict[str, str]) -> None:
    for rel, digest in expected.items():
        path = _require_file(plugin_dir / rel, "installed plugin guidance")
        actual = _sha256_file(path)
        if actual != digest:
            raise VerifyError(f"plugin SHA-256 mismatch for {path}: installed={actual} expected={digest}")


def _assert_project_plugin(project_dir: Path, venv: Path) -> None:
    plugin_dir = project_dir / ".agents" / "plugins" / "oh-bros"
    missing = [rel for rel in PLUGIN_REQUIRED_RELS if not (plugin_dir / rel).is_file()]
    if missing:
        raise VerifyError(f"project plugin missing bundled skills/hooks: {missing}")
    python = _venv_python(venv)
    mcp = python.with_name("oh-bros-mcp.exe" if os.name == "nt" else "oh-bros-mcp")
    servers = _read_json(plugin_dir / "mcp_config.json").get("mcpServers")
    if not isinstance(servers, dict) or set(servers) != {"oh-bros"}:
        raise VerifyError("expected exactly one managed oh-bros MCP server")
    server = servers["oh-bros"]
    if not isinstance(server, dict) or server.get("command") != str(mcp) or server.get("args") != [] or not mcp.is_file():
        raise VerifyError(f"managed MCP command must use {mcp} without arguments")

    events = {
        "SessionStart": "session-start", "PreToolUse": "pre-tool", "PostToolUse": "post-tool",
        "PreInvocation": "pre-invocation", "Stop": "stop",
    }
    hooks = _read_json(plugin_dir / "hooks.json")
    group = hooks.get("oh-bros-lifecycle")
    if set(hooks) != {"oh-bros-lifecycle"} or not isinstance(group, dict) or set(group) != set(events):
        raise VerifyError("unexpected or missing managed hook groups/events")
    # The shim may start with a system Python; its third argument must select this venv.
    launchers = {python}
    base = getattr(sys, "_base_executable", None)
    if base:
        launchers.add(Path(base))
    for name in ("python3", "python"):
        found = shutil.which(name)
        if found:
            launchers.add(Path(found))
    for event, action in events.items():
        entries = group[event]
        if event in ("PreToolUse", "PostToolUse"):
            if not isinstance(entries, list) or len(entries) != 1 or not isinstance(entries[0], dict):
                raise VerifyError(f"expected one managed hook matcher for {event}")
            if event == "PostToolUse":
                matcher = entries[0].get("matcher")
                required = {"read_file", "Read", "view_file", "view_file_outline", "view_code_item"}
                if not isinstance(matcher, str) or not required.issubset(matcher.split("|")):
                    raise VerifyError("managed PostToolUse matcher missing read tools")
            entries = entries[0].get("hooks")
        if not isinstance(entries, list) or len(entries) != 1 or not isinstance(entries[0], dict):
            raise VerifyError(f"expected one managed hook command for {event}")
        entry = entries[0]
        if entry.get("type") != "command" or not isinstance(entry.get("command"), str):
            raise VerifyError(f"invalid managed hook for {event}")
        try:
            argv = shlex.split(entry["command"], posix=os.name != "nt")
        except ValueError as exc:
            raise VerifyError(f"invalid managed hook quoting for {event}") from exc
        if os.name == "nt":
            argv = [arg.removeprefix('"').removesuffix('"') for arg in argv]
        if (len(argv) != 4 or Path(argv[0]) not in launchers or Path(argv[1]) != plugin_dir / "hook_shim.py"
                or Path(argv[2]) != python or argv[3] != action):
            raise VerifyError(f"stale or invalid managed hook command for {event}: {argv}")


def _cli_help_setup_doctor(
    cli: Path, project_dir: Path, cwd: Path, env: dict[str, str], guidance_hashes: dict[str, str]
) -> None:
    if not cli.is_file():
        raise VerifyError(f"CLI entrypoint missing: {cli}")
    _run([str(cli), "--help"], cwd=cwd, env=env)
    _run(
        [str(cli), "setup", "--scope", "project", "--project-dir", str(project_dir)],
        cwd=cwd,
        env=env,
    )
    _run([str(cli), "setup", "--scope", "global"], cwd=cwd, env=env)
    _run([str(cli), "doctor"], cwd=cwd, env=env)
    _assert_project_plugin(project_dir, cli.parent.parent)
    _assert_plugin_skill_hashes(project_dir / ".agents" / "plugins" / "oh-bros", guidance_hashes)
    _assert_plugin_skill_hashes(Path(env["OH_BROS_GLOBAL_PLUGIN_DIR"]), guidance_hashes)


def _uninstall_plugins(cli: Path, project_dir: Path, cwd: Path, env: dict[str, str]) -> None:
    for scope, plugin_dir, args in (
        ("project", project_dir / ".agents" / "plugins" / "oh-bros", ["--project-dir", str(project_dir)]),
        ("global", Path(env["OH_BROS_GLOBAL_PLUGIN_DIR"]), []),
    ):
        _run([str(cli), "uninstall", "--scope", scope, *args], cwd=cwd, env=env)
        if os.path.lexists(plugin_dir):
            raise VerifyError(f"managed {scope} plugin still present after uninstall: {plugin_dir}")


def _seed_v6_history(python: Path, cwd: Path, env: dict[str, str], project_dir: Path) -> dict[str, object]:
    seed = r"""
import json, sqlite3, sys
from datetime import datetime, timezone
from pathlib import Path
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger

project_dir = Path(sys.argv[1])
paths = resolve_paths()
ensure_dirs(paths)
Ledger(paths.db_path)
now = datetime.now(timezone.utc).isoformat()
conn = sqlite3.connect(str(paths.db_path))
conn.execute("PRAGMA foreign_keys = ON")

def columns(table):
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}

def insert(table, values):
    filtered = {key: value for key, value in values.items() if key in columns(table)}
    names = ", ".join(filtered)
    placeholders = ", ".join("?" for _ in filtered)
    conn.execute(f"INSERT INTO {table} ({names}) VALUES ({placeholders})", tuple(filtered.values()))

insert("runs", {
    "run_id": "lifecycle-run-v6",
    "project_root": str(project_dir),
    "objective": "seeded v6 history",
    "status": "active",
    "created_at": now,
    "updated_at": now,
    "norm_project_root": str(project_dir),
})
insert("tasks", {
    "task_id": "t-lifecycle01",
    "run_id": "lifecycle-run-v6",
    "request_id": "seed-request",
    "role": "implement",
    "agent_id": "seed-agent",
    "family": "seed",
    "state": "accepted",
    "revision": 2,
    "attempt": 1,
    "brief_json": "{}",
    "digest": "seed-digest",
    "created_at": now,
    "updated_at": now,
})
insert("decisions", {
    "run_id": "lifecycle-run-v6",
    "task_id": "t-lifecycle01",
    "revision": 2,
    "decision": "accept",
    "feedback": "seeded decision",
    "created_at": now,
})
insert("attempt_phases", {
    "run_id": "lifecycle-run-v6",
    "task_id": "t-lifecycle01",
    "attempt": 1,
    "total_s": 1.25,
    "created_at": now,
})
insert("leases", {
    "slot_id": "lifecycle-lease",
    "account_key": "seed-account",
    "task_id": "t-lifecycle01",
    "attempt": 1,
    "pid": 1,
    "heartbeat_at": now,
    "expires_at": now,
})
conn.commit()
conn.close()
print(json.dumps({"db_path": str(paths.db_path)}))
"""
    completed = _run([str(python), "-c", seed, str(project_dir)], cwd=cwd, env=env)
    db_path = Path(json.loads(completed.stdout.strip().splitlines()[-1])["db_path"])
    snapshot = _history_snapshot(db_path)
    if snapshot["runs"] != 1 or snapshot["tasks"] != 1 or snapshot["decisions"] != 1:
        raise VerifyError(f"failed to seed v6 history: {snapshot}")
    if snapshot["attempt_phases"] != 1 or snapshot["leases"] != 1:
        raise VerifyError(f"failed to seed v6 phases/leases: {snapshot}")
    return snapshot


def _history_snapshot(db_path: Path) -> dict[str, object]:
    if not db_path.is_file():
        raise VerifyError(f"missing ledger database: {db_path}")
    conn = sqlite3.connect(str(db_path))
    try:
        def count(table: str) -> int:
            try:
                row = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
            except sqlite3.Error as exc:
                raise VerifyError(f"unable to read {table}: {exc}") from exc
            return int(row[0]) if row else 0

        run = conn.execute(
            "SELECT run_id, objective FROM runs WHERE run_id = ?",
            ("lifecycle-run-v6",),
        ).fetchone()
        task = conn.execute(
            "SELECT task_id, state, revision FROM tasks WHERE task_id = ?",
            ("t-lifecycle01",),
        ).fetchone()
        decision = conn.execute(
            "SELECT decision, feedback FROM decisions WHERE task_id = ?",
            ("t-lifecycle01",),
        ).fetchone()
        phase = conn.execute(
            "SELECT total_s FROM attempt_phases WHERE task_id = ? AND attempt = 1",
            ("t-lifecycle01",),
        ).fetchone()
        lease = conn.execute(
            "SELECT slot_id, task_id FROM leases WHERE slot_id = ?",
            ("lifecycle-lease",),
        ).fetchone()
        return {
            "runs": 1 if run else 0,
            "tasks": 1 if task else 0,
            "decisions": 1 if decision else 0,
            "attempt_phases": 1 if phase else 0,
            "leases": 1 if lease else 0,
            "run": list(run) if run else None,
            "task": list(task) if task else None,
            "decision": list(decision) if decision else None,
            "phase": list(phase) if phase else None,
            "lease": list(lease) if lease else None,
            "run_count": count("runs"),
            "task_count": count("tasks"),
            "decision_count": count("decisions"),
            "phase_count": count("attempt_phases"),
            "lease_count": count("leases"),
        }
    finally:
        conn.close()


def _assert_history_preserved(before: dict[str, object], after: dict[str, object]) -> None:
    for key in ("run", "task", "decision", "phase", "lease"):
        if before.get(key) != after.get(key):
            raise VerifyError(f"lost seeded history for {key}: before={before.get(key)} after={after.get(key)}")
    for key in ("run_count", "task_count", "decision_count", "phase_count", "lease_count"):
        if int(after[key]) < int(before[key]):
            raise VerifyError(f"lost {key}: before={before[key]} after={after[key]}")


def cmd_verify_lifecycle(wheel: Path, dist_manifest_path: Path, baseline_wheel: Path) -> None:
    wheel = _require_file(wheel, "candidate wheel")
    dist_manifest = _read_json(dist_manifest_path)
    expected_wheel_sha = dist_manifest.get("wheel_sha256")
    expected_dash_sha = dist_manifest.get("dashboard_sha256")
    if not isinstance(expected_wheel_sha, str) or not isinstance(expected_dash_sha, str):
        raise VerifyError("dist-manifest missing wheel_sha256 or dashboard_sha256")
    actual_wheel_sha = _sha256_file(wheel)
    if actual_wheel_sha != expected_wheel_sha:
        raise VerifyError(
            f"candidate wheel SHA-256 mismatch: wheel={actual_wheel_sha} manifest={expected_wheel_sha}"
        )
    recorded_name = dist_manifest.get("wheel_filename")
    if isinstance(recorded_name, str) and recorded_name and recorded_name != wheel.name:
        raise VerifyError(
            f"candidate wheel filename mismatch: wheel={wheel.name} manifest={recorded_name}"
        )
    _require_file(baseline_wheel, "baseline wheel")
    if dist_manifest.get("baseline_wheel") != baseline_wheel.name:
        raise VerifyError("missing or mismatched baseline wheel filename in dist-manifest")
    if _sha256_file(baseline_wheel) != dist_manifest.get("baseline_sha256"):
        raise VerifyError("baseline wheel SHA-256 mismatch or missing baseline_sha256")

    repo_root = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="oh-bros-lifecycle-") as raw_tmp:
        tmp = Path(raw_tmp).resolve()
        if repo_root in tmp.parents or tmp == repo_root:
            raise VerifyError("lifecycle temp dir must be outside the source tree")

        clean_root = tmp / "clean"
        clean_project = clean_root / "project"
        clean_data = clean_root / "data"
        clean_config = clean_root / "config"
        clean_cache = clean_root / "cache"
        for path in (clean_project, clean_data, clean_config, clean_cache):
            path.mkdir(parents=True)
        clean_env = _isolated_env(os.environ, clean_data, clean_config, clean_cache)
        clean_venv = clean_root / "venv"
        clean_python = _create_venv(clean_venv, clean_root, clean_env)
        _install_wheel(clean_python, wheel, clean_root, clean_env)
        clean_hashes = _assert_installed_identity(clean_python, clean_venv, expected_dash_sha, clean_root, clean_env)
        _cli_help_setup_doctor(_venv_cli(clean_venv), clean_project, clean_root, clean_env, clean_hashes)
        _uninstall_plugins(_venv_cli(clean_venv), clean_project, clean_root, clean_env)

        upgrade_root = tmp / "upgrade"
        upgrade_project = upgrade_root / "project"
        upgrade_data = upgrade_root / "data"
        upgrade_config = upgrade_root / "config"
        upgrade_cache = upgrade_root / "cache"
        for path in (upgrade_project, upgrade_data, upgrade_config, upgrade_cache):
            path.mkdir(parents=True)
        sentinel = upgrade_project / ".agents" / "plugins" / "user-plugin" / "USER_SENTINEL.txt"
        sentinel.parent.mkdir(parents=True)
        sentinel.write_text("user-sentinel-keep\n", encoding="utf-8")
        user_config = upgrade_config / "preferences.yaml"
        user_config.write_text("disabled_agents: []\nuser_note: keep-me\n", encoding="utf-8")
        user_notes = upgrade_config / "user-notes.txt"
        user_notes.write_text("user-config-keep\n", encoding="utf-8")
        upgrade_env = _isolated_env(os.environ, upgrade_data, upgrade_config, upgrade_cache)
        upgrade_venv = upgrade_root / "venv"
        upgrade_python = _create_venv(upgrade_venv, upgrade_root, upgrade_env)
        _install_wheel(upgrade_python, baseline_wheel, upgrade_root, upgrade_env)
        _run([str(_venv_cli(upgrade_venv)), "setup", "--scope", "project", "--project-dir", str(upgrade_project)],
             cwd=upgrade_root, env=upgrade_env)
        before = _seed_v6_history(upgrade_python, upgrade_root, upgrade_env, upgrade_project)
        db_path = upgrade_data / "oh-bros.sqlite"
        _install_wheel(upgrade_python, wheel, upgrade_root, upgrade_env, upgrade=True)
        _install_wheel(upgrade_python, wheel, upgrade_root, upgrade_env, upgrade=True)
        upgrade_hashes = _assert_installed_identity(
            upgrade_python, upgrade_venv, expected_dash_sha, upgrade_root, upgrade_env
        )
        for _ in range(2):
            _cli_help_setup_doctor(_venv_cli(upgrade_venv), upgrade_project, upgrade_root, upgrade_env, upgrade_hashes)
        after = _history_snapshot(db_path)
        _assert_history_preserved(before, after)
        if user_config.read_text(encoding="utf-8") != "disabled_agents: []\nuser_note: keep-me\n":
            raise VerifyError("user config was modified during upgrade")
        if user_notes.read_text(encoding="utf-8") != "user-config-keep\n":
            raise VerifyError("user config sentinel was modified during upgrade")
        if sentinel.read_text(encoding="utf-8") != "user-sentinel-keep\n":
            raise VerifyError("user sentinel was modified during upgrade")
        _uninstall_plugins(_venv_cli(upgrade_venv), upgrade_project, upgrade_root, upgrade_env)
        _run(
            [str(upgrade_python), "-m", "pip", "uninstall", "-y", "oh-bros"],
            cwd=upgrade_root,
            env=upgrade_env,
        )
        if _venv_cli(upgrade_venv).exists():
            raise VerifyError("CLI entrypoint still present after pip uninstall")
        import_probe = _run(
            [str(upgrade_python), "-c", "import oh_bros"],
            cwd=upgrade_root,
            env=upgrade_env,
            check=False,
        )
        if import_probe.returncode == 0:
            raise VerifyError("oh_bros is still importable after pip uninstall")
        if sentinel.read_text(encoding="utf-8") != "user-sentinel-keep\n":
            raise VerifyError("user sentinel file was damaged by uninstall")
        if user_config.read_text(encoding="utf-8") != "disabled_agents: []\nuser_note: keep-me\n":
            raise VerifyError("user config was damaged by uninstall")
        if user_notes.read_text(encoding="utf-8") != "user-config-keep\n":
            raise VerifyError("user config sentinel was damaged by uninstall")


def _absolute_path(value: str) -> Path:
    return Path(value).resolve()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Verify Oh-Bros release bundle hashes and lifecycle.")
    sub = parser.add_subparsers(dest="command", required=True)

    manifest = sub.add_parser("manifest", help="Write a dashboard SHA-256 manifest.")
    manifest.add_argument("--html", required=True, type=Path)
    manifest.add_argument("--sha", required=True)
    manifest.add_argument("--job", required=True)
    manifest.add_argument("--out", required=True, type=Path)

    verify_input = sub.add_parser("verify-input", help="Verify and atomically replace packaging HTML.")
    verify_input.add_argument("--artifact-html", required=True, type=_absolute_path)
    verify_input.add_argument("--manifest", required=True, type=_absolute_path)
    verify_input.add_argument("--target", required=True, type=_absolute_path)
    verify_input.add_argument("--expected-commit", default=None)

    verify_dist = sub.add_parser("verify-dist", help="Verify wheel/sdist dashboard hashes.")
    verify_dist.add_argument("--dist-dir", required=True, type=_absolute_path)
    verify_dist.add_argument("--manifest", required=True, type=_absolute_path)
    verify_dist.add_argument("--out", required=True, type=_absolute_path)
    verify_dist.add_argument("--baseline-wheel", type=_absolute_path)

    lifecycle = sub.add_parser("verify-lifecycle", help="Install, upgrade, and uninstall a candidate wheel.")
    lifecycle.add_argument("--wheel", required=True, type=_absolute_path)
    lifecycle.add_argument("--dist-manifest", required=True, type=_absolute_path)
    lifecycle.add_argument("--baseline-wheel", required=True, type=_absolute_path)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "manifest":
            cmd_manifest(args.html, args.sha, args.job, args.out)
        elif args.command == "verify-input":
            cmd_verify_input(args.artifact_html, args.manifest, args.target, args.expected_commit)
        elif args.command == "verify-dist":
            cmd_verify_dist(args.dist_dir, args.manifest, args.out, args.baseline_wheel)
        elif args.command == "verify-lifecycle":
            cmd_verify_lifecycle(args.wheel, args.dist_manifest, args.baseline_wheel)
        else:
            raise VerifyError(f"unknown command: {args.command}")
    except VerifyError as exc:
        print(f"verify_release_bundle: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
