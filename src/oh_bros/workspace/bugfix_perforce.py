"""Deliver a reviewed non-Git snapshot into a separate, explicitly authorized P4 client."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from collections.abc import Mapping
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

from oh_bros.workspace import perforce
from oh_bros.workspace.isolation import is_reparse_or_symlink
from oh_bros.workspace.snapshot_evidence import _is_safe_repo_rel, _sha256


def _check_file(root: Path, name: str, expected: str | None) -> Path:
    path = root
    for part in name.split("/"):
        path /= part
        if is_reparse_or_symlink(path):
            raise ValueError(f"Redirected path: {path}")
    if path.exists() and (not path.is_file() or path.stat().st_nlink != 1):
        raise ValueError(f"Expected a regular, unshared file: {path}")
    if _sha256(path) != expected:
        raise ValueError(f"File differs from the reviewed snapshot or baseline: {path}")
    return path


def _install(root: Path, snapshot: Path, name: str, before: str | None, after: str) -> None:
    source = _check_file(snapshot, name, after)
    target = _check_file(root, name, before)
    target.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=target.parent, delete=False) as stream:
        staged = Path(stream.name)
    try:
        shutil.copyfile(source, staged)
        if _sha256(staged) != after:
            raise ValueError(f"Snapshot changed during delivery: {name}")
        _check_file(root, name, before)
        if before is None:
            # Create only if absent, including when a concurrent add races the check.
            target.hardlink_to(staged)
        else:
            shutil.copymode(target, staged)
            staged.replace(target)
    finally:
        staged.unlink(missing_ok=True)


def _opened(root: Path) -> dict[str, tuple[str, str]]:
    entries, ok = perforce.list_p4_opened(root)
    if not ok or any(not entry.rel_path for entry in entries):
        raise ValueError("Could not verify P4 opened files and client mappings")
    return {str(entry.rel_path): (entry.change, entry.action) for entry in entries}


def _command(root: Path, *args: str, payload: str | None = None) -> str:
    result = perforce._run_p4(root, ["-d", str(root), *args], stdin_text=payload)
    if result.returncode or result.stderr.strip():
        raise ValueError(f"P4 {' '.join(args)} failed: {(result.stderr or result.stdout).strip()[:400]}")
    return result.stdout


def _check_new_paths(root: Path, additions: set[str]) -> None:
    # An absent local path can also be a tracked, unopened deletion. A missing
    # record from a failed fstat must never be interpreted as a new file.
    for name in additions:
        result = perforce._run_p4(root, ["-d", str(root), "-x", "-", "-ztag", "fstat"],
                                  stdin_text=f"./{perforce.escape_p4_path(name)}\n")
        error = result.stderr.strip()
        if result.returncode or error:
            if not result.stdout.strip() and "\n" not in error and error.endswith(" - no such file(s)."):
                continue
            raise ValueError(f"P4 fstat failed for addition {name}: {error[:400]}")
        records = perforce.parse_ztag_records(result.stdout)
        if (result.stdout.strip() and not records) or any(
            record.get("action") or record.get("haveRev") or record.get("headAction") not in ("delete", "move/delete")
            for record in records
        ):
            raise ValueError(f"Cannot add over an existing depot file or local deletion: {name}")


def _preflight(root: Path, snapshot: Path, files: Mapping[str, Mapping[str, str | None]],
               client_name: str) -> dict[str, tuple[str, str]]:
    if not files or not client_name or any(not path.is_dir() or is_reparse_or_symlink(path) for path in (root, snapshot)):
        raise ValueError("Require a client, a nonempty manifest and regular workspace and snapshot directories")
    info = perforce.detect_p4_workspace(root)
    if not info.is_p4 or info.client_name != client_name:
        raise ValueError(f"P4 client mismatch: expected {client_name}, found {info.client_name or info.error}")
    if root.resolve().is_relative_to(snapshot.resolve()) or snapshot.resolve().is_relative_to(root.resolve()):
        raise ValueError("Snapshot and P4 delivery directories must be disjoint")
    opened = _opened(root)
    insensitive = info.case_insensitive or os.name == "nt"
    occupied = {name.casefold() if insensitive else name for name in opened}
    existing = []
    for name, entry in files.items():
        if (not _is_safe_repo_rel(name) or perforce._safe_rel(name) != name or ".git" in name.casefold().split("/")
                or name.casefold() in {".p4config", os.environ.get("P4CONFIG", "").casefold()}):
            raise ValueError(f"Unsafe P4 path: {name!r}")
        key = name.casefold() if insensitive else name
        if key in occupied:
            raise ValueError(f"P4 path already opened or duplicated: {name}")
        occupied.add(key)
        before, after = entry["baseline_sha256"], entry["new_sha256"]
        operation = "add" if before is None else "delete" if after is None else "modify"
        if before == after or entry["op"] != operation:
            raise ValueError(f"Invalid snapshot operation: {name}")
        _check_file(root, name, before)
        _check_file(snapshot, name, after)
        if before is not None:
            existing.append(name)

    specs = ["./" + perforce.escape_p4_path(name) for name in files]
    mapped = perforce.resolve_p4_where_paths(root, specs)
    if set(mapped.values()) != {root / name for name in files}:
        raise ValueError("Missing or ambiguous P4 client mapping")
    _check_new_paths(root, files.keys() - set(existing))
    if existing:
        tracked = perforce.inspect_p4_concrete_paths(root, existing)
        for name in existing:
            record = tracked.get(name, {})
            if not record.get("haveRev") or record.get("action"):
                raise ValueError(f"Missing P4 revision or file already open: {name}")
        # Unlike a snapshot hash, this detects work that was already dirty before diagnosis.
        paths = "".join(f"./{perforce.escape_p4_path(name)}\n" for name in existing)
        if dirty := _command(root, "-x", "-", "diff", "-se", payload=paths).strip():
            raise ValueError(f"Unopened client edits: {dirty[:400]}")
    return opened


def deliver_p4_bugfix(
    project_root: Path,
    snapshot: Path,
    files: Mapping[str, Mapping[str, str | None]],
    *,
    client_name: str,
    moves: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Apply only pinned manifest entries. The host verifies review and authorization first.

    On partial failure leave the pending CL intact and identify unfinished work for inspection.
    """
    moves = moves or {}
    change: str | None = None
    completed: list[str] = []
    try:
        expected = _preflight(project_root, snapshot, files, client_name)
        destinations = set(moves.values())
        if len(destinations) != len(moves) or any(
            source not in files or target not in files or files[source]["op"] != "delete" or files[target]["op"] != "add"
            for source, target in moves.items()
        ):
            raise ValueError("Each move must pair a reviewed deletion with a distinct addition")

        # A fresh empty form prevents p4 change from importing the default CL.
        form = "Change: new\n\nDescription:\n\tOh-Bros reviewed bugfix\n\nFiles:\n"
        receipt = _command(project_root, "change", "-i", payload=form)
        match = re.search(r"(?m)^Change ([1-9][0-9]*) created\b", receipt)
        if not match:
            raise ValueError("Could not confirm the new CL number, inspect pending changelists before retrying")
        change = match[1]

        def check_ownership() -> None:
            if _opened(project_root) != expected:
                raise ValueError(f"Unexpected P4 opened files, actions or CL ownership during delivery to {change}")

        check_ownership()
        for name in sorted(files.keys() - destinations):
            entry = files[name]
            before, after = entry["baseline_sha256"], entry["new_sha256"]
            _check_file(project_root, name, before)
            spec = "./" + perforce.escape_p4_path(name)
            if before is not None:
                action = "edit" if after is not None or name in moves else "delete"
                _command(project_root, action, "-c", change, spec)
                expected[name] = (change, action)
                check_ownership()
            if name in moves:
                target = moves[name]
                _check_file(project_root, name, before)
                _check_file(project_root, target, None)
                _command(project_root, "move", "-c", change, spec, "./" + perforce.escape_p4_path(target))
                expected[name], expected[target] = (change, "move/delete"), (change, "move/add")
                check_ownership()
                _install(project_root, snapshot, target, before, str(files[target]["new_sha256"]))
                completed.append(target)
            elif after is not None:
                _install(project_root, snapshot, name, before, after)
                if before is None:
                    # add -f interprets reserved characters literally, not as %xx escapes.
                    literal = ["-f"] if spec != "./" + name else []
                    _command(project_root, "add", "-c", change, *literal, "./" + name)
                    expected[name] = (change, "add")
                    check_ownership()
            _check_file(project_root, name, after)
            completed.append(name)
        check_ownership()
        for name, entry in files.items():
            _check_file(project_root, name, entry["new_sha256"])
        return {"ok": True, "change": change, "files": sorted(completed)}
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as exc:
        return {"ok": False, "change": change, "error": str(exc), "completed": completed,
                "remaining": sorted(files.keys() - set(completed))}
