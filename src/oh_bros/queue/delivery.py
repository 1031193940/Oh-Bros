"""Explicit verified queue delivery. The host never publishes a remote revision."""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import subprocess
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from oh_bros.quality import verifier
from oh_bros.queue.ag_bridge import runtime_lock
from oh_bros.queue.conflict import WorkspaceConditions, _item, _release
from oh_bros.queue.dispatcher import (
    Row,
    _card,
    _digest,
    _initial,
    _iso,
    _now,
    _runs,
    _runtime,
    _settled,
    _snapshot_files,
    _wake,
    cleanup_isolation,
    delivery_proofs,
    isolation_fingerprint,
    live_tree,
    owned_isolation,
    related_runs,
)
from oh_bros.queue.prescan import _git, _git_dirty, _git_head, _local, _p4_changes
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, normalize_project_root
from oh_bros.workspace import bugfix_perforce as p4
from oh_bros.workspace import integrator, perforce
from oh_bros.workspace.project_contract import load_project_contract


def _checks(root: Path, main: Path, changed: list[str]) -> None:
    # Project commands and frozen tests come from the real project, never from an unreviewed edit.
    contract = load_project_contract(main)
    checks, frozen = verifier.merge_effective_checks([], contract, scope_paths=changed)
    if not checks or not all(c.check for c in checks):
        raise ConflictError("no executable project checks")
    with TemporaryDirectory() as scratch:
        freeze = verifier.freeze_test_paths(source_root=main, run_dir=Path(scratch), frozen_paths=frozen)
        report = verifier.verify_with_frozen_overlay(
            work_dir=root, project_root=main, checks=checks, contract=contract, changed_files=changed, freeze_dir=freeze
        )
    if (
        not report.all_passed
        or report.test_tampering_detected
        or report.overlay_errors
        or report.unrestored_artifacts
        or {c.id for c in report.checks if c.passed and c.exit_code == 0} != {c.id for c in checks}
    ):
        raise ConflictError("project verification failed")


def _changed(row: Row, fp: str) -> list[str]:
    root = Path(row["isolation_path"])
    if row["base_fingerprint"].startswith("p4:"):
        return [c.path for c in _p4_changes(root, row["base_fingerprint"])]
    return [
        p.decode()
        for p in _git(root, "diff", "--no-renames", "--name-only", "-z", row["base_fingerprint"], fp, "--").split(b"\0")
        if p
    ]


def verify_queue_item_isolation(ledger: Ledger, item_id: str, *, expected_revision: int | None = None) -> Row:
    """No caller-supplied check results, file lists, execution roots or fingerprints."""
    with ledger._tx(immediate=True) as conn:
        row = _item(conn, item_id, expected_revision)
        if row["state"] not in ("running", "handed_off") or row["scope_released"] or row["requeue_requested"]:
            raise ConflictError("inactive isolation")
        conn.execute(
            """UPDATE queue_items SET last_verified_ok=0,revision=revision+1,updated_at=?
                        WHERE item_id=?""",
            (_iso(_now()), item_id),
        )
        row = _item(conn, item_id)
    root = owned_isolation(ledger, row)
    fp = isolation_fingerprint(row)
    _checks(root, Path(row["norm_project_root"]), _changed(row, fp))
    if owned_isolation(ledger, row) != root or isolation_fingerprint(row) != fp:
        raise ConflictError("isolation changed during verification")
    with ledger._tx(immediate=True) as conn:
        cur = conn.execute(
            """UPDATE queue_items SET last_verified_ok=1,last_verified_fp=?,revision=revision+1,updated_at=?
               WHERE item_id=? AND dispatch_gen=? AND isolation_path=? AND revision=? AND state=?
               AND scope_released=0 AND requeue_requested=0""",
            (fp, _iso(_now()), item_id, row["dispatch_gen"], row["isolation_path"], row["revision"], row["state"]),
        )
        if not cur.rowcount:
            raise ConflictError("verification superseded")
        return _item(conn, item_id)


@contextmanager
def _apply_mutex(ledger: Ledger, path: Path) -> Iterator[None]:
    owner = "queue-" + secrets.token_hex(10)
    if not ledger.acquire_apply_lock(path, owner, os.getpid(), ttl_s=3600):
        raise ConflictError("workspace busy")
    try:
        yield
    finally:
        ledger.release_apply_lock(path, owner)


def _commit(path: Path, tree: str, *parents: str) -> str:
    args = [arg for parent in parents for arg in ("-p", parent)]
    return _git(path, "commit-tree", tree, *args, "-m", "Deliver verified queue changes").decode().strip()


def _merge_git(row: Row, fp: str, guard: Callable[[], None]) -> Row:
    main, iso = Path(row["norm_project_root"]), Path(row["isolation_path"])
    branch = integrator._branch_ref(main)
    ref = "refs/heads/" + row["isolation_ref"]
    base = row["base_fingerprint"]
    if not branch.startswith("refs/heads/") or integrator._branch_ref(iso) != ref or _git_dirty(main):
        raise ConflictError("dirty or detached project or unexpected queue branch")
    head, tip = _git_head(main), _git_head(iso)
    for rev in (head, tip):
        _git(main, "merge-base", "--is-ancestor", base, rev)
    if live_tree(iso) != fp or _git(iso, "ls-files", "-u"):
        raise ConflictError("unresolved or changed isolation")
    if _git_dirty(iso):
        # Pin uncommitted edits on the queue branch only. Keep a stable tip for crash recovery.
        _git(iso, "add", "-A", "--", ".")
        if _git(iso, "write-tree").decode().strip() != fp:
            raise ConflictError("isolation moved while pinning")
        commit = _commit(iso, fp, tip)
        _git(iso, "update-ref", ref, commit, tip)
        tip = commit
    if _git(iso, "rev-parse", tip + "^{tree}").decode().strip() != fp:
        raise ConflictError("unverified queue tip")
    common = _git(main, "merge-base", "--all", head, tip).decode().splitlines()
    if common == [tip]:
        guard()
        return {"commit": head, "tip": tip, "included": True}
    if common != [base]:
        raise ConflictError("ambiguous queue merge base")
    try:
        candidate = _git(main, "merge-tree", "--write-tree", "--name-only", head, tip).decode().splitlines()[0]
    except subprocess.CalledProcessError as exc:
        conflicts = exc.stdout.decode(errors="replace").splitlines()[1:]
        raise ConflictError("Git merge conflict: " + "\n".join(conflicts)) from exc
    target = tip if head == base else _commit(main, candidate, head, tip)
    if head != base:
        with TemporaryDirectory() as tmp:
            test = Path(tmp) / "merged"
            _git(main, "worktree", "add", "--detach", str(test), target)
            try:
                _checks(test, main, _changed(row, candidate))
                if _git_head(test) != target or _git_dirty(test) or live_tree(test) != candidate:
                    raise ConflictError("verification tree drift")
            finally:
                _git(main, "worktree", "remove", "--force", str(test))
    if (
        _git_head(main) != head
        or _git_dirty(main)
        or integrator._branch_ref(main) != branch
        or integrator._branch_ref(iso) != ref
        or _git_head(iso) != tip
        or _git_dirty(iso)
    ):
        raise ConflictError("branch moved during preflight")
    guard()
    integrator._move_git_tree(main, branch, head, head, target, on_prepared=lambda: None, recovering=False)
    if _git_head(main) != target or _git_dirty(main) or live_tree(main) != candidate:
        raise ConflictError("delivered tree mismatch")
    return {"commit": target, "tip": tip, "tree": candidate}


def _merge_file(tmp: Path, name: str, h: bytes | None, o: bytes | None, t: bytes | None) -> bytes | None:
    if h == o or h == t:
        return t
    if t == o:
        return h
    if h is None or o is None or t is None or any(b"\0" in data for data in (h, o, t)):
        raise ConflictError(f"P4 add/delete or binary conflict: {name}")
    for key, raw in zip(("H", "O", "T"), (h, o, t), strict=True):
        try:
            raw.decode("utf-8")
        except UnicodeDecodeError:
            raise ConflictError(f"P4 encoding conflict: {name}") from None
        (tmp / key).write_bytes(raw)
    result = subprocess.run(
        ["git", "merge-file", "-p", "H", "O", "T"],
        cwd=tmp,
        capture_output=True,
        timeout=30,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    if result.returncode:
        raise ConflictError(f"P4 merge conflict: {name}")
    return result.stdout


def _bytes(path: Path) -> bytes | None:
    try:
        if path.stat().st_nlink != 1:
            raise ConflictError("shared P4 file")
        return path.read_bytes()
    except FileNotFoundError:
        return None


def _hash(raw: bytes | None) -> str | None:
    return hashlib.sha256(raw).hexdigest() if raw is not None else None


def _pending(main: Path, number: str, info: perforce.P4WorkspaceInfo) -> None:
    if not re.fullmatch("[1-9][0-9]*", number):
        raise ConflictError("invalid pending CL")
    records = perforce.parse_ztag_records(p4._command(main, "-ztag", "change", "-o", number))
    if (
        not info.user_name
        or len(records) != 1
        or records[0].get("Status") != "pending"
        or records[0].get("Change") != number
        or records[0].get("Client") != info.client_name
        or records[0].get("User") != info.user_name
    ):
        raise ConflictError("pending CL ownership mismatch")


def _merge_p4(ledger: Ledger, row: Row, fp: str, pending_cl: str | None, guard: Callable[[], None]) -> Row:
    main, iso = Path(row["norm_project_root"]), Path(row["isolation_path"])
    info = perforce.detect_p4_workspace(main)
    manifest = json.loads((iso / "base_manifest.json").read_bytes())
    if (
        not info.is_p4
        or not info.client_name
        or info.client_name != manifest["source_client"]
        or not info.client_root
        or normalize_project_root(info.client_root) != row["norm_project_root"]
    ):
        raise ConflictError("P4 client mismatch")
    changes = list(_p4_changes(iso, row["base_fingerprint"]))
    opened = p4._opened(main)
    receipt = _runtime(ledger, row, "p4")
    if receipt.exists():
        saved = json.loads(receipt.read_bytes())
        if saved["fp"] == fp and all(
            opened.get(n) == (saved["change"], action) and _hash(_bytes(_local(main, n))) == digest
            for n, (action, digest) in saved["files"].items()
        ):
            _pending(main, saved["change"], info)
            guard()
            return saved
    if pending_cl:
        _pending(main, pending_cl, info)
    names = [c.path for c in changes]
    for name in names:
        if (
            perforce._safe_rel(name) != name
            or name.casefold() in {".p4config", os.getenv("P4CONFIG", "").casefold()}
            or ".git" in name.casefold().split("/")
        ):
            raise ConflictError(f"unsafe P4 path: {name}")
        if name in opened and opened[name][0] != pending_cl:
            raise ConflictError(f"{name} already opened in another CL")
    specs = ["./" + perforce.escape_p4_path(n) for n in names]
    mapped = perforce.resolve_p4_where_paths(main, specs, raise_on_error=True)
    if {normalize_project_root(p) for p in mapped.values()} != {normalize_project_root(main / n) for n in names}:
        raise ConflictError("ambiguous P4 mapping")
    original = {e["relpath"]: e for e in manifest["files"]}
    tracked = perforce.inspect_p4_concrete_paths(main, [n for n in names if n in original], raise_on_error=True)
    for name in original.keys() & set(names):
        if tracked.get(name, {}).get("depotFile") != original[name]["depotFile"]:
            raise ConflictError(f"P4 mapping changed: {name}")
    p4._check_new_paths(main, set(names) - original.keys() - opened.keys())
    with TemporaryDirectory() as scratch:
        tmp = Path(scratch)
        merged = tmp / "merged"
        merged.mkdir()
        image = {}
        modes = {}
        for name in sorted(original.keys() | opened.keys() | set(names)):
            raw = _bytes(_local(main, name))
            image[name] = _hash(raw)
            if raw is not None:
                modes[name] = (main / name).stat().st_mode
                dest = _local(merged, name)
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(raw)
        operations = {}
        actions = {}
        for change in changes:
            name = change.path
            dest = _local(merged, name)
            result = _merge_file(tmp, name, _bytes(dest), change.old, change.new)
            action = "add" if change.old is None else "delete" if result is None else "edit"
            if name in opened and opened[name][1] != action:
                raise ConflictError(f"incompatible open action: {name}")
            if result is None:
                dest.unlink(missing_ok=True)
            else:
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(result)
            actions[name] = action
            operations[name] = (image[name], _hash(result))
        candidate = _digest(_snapshot_files(merged))
        _checks(merged, main, names)
        if (
            candidate != _digest(_snapshot_files(merged))
            or opened != p4._opened(main)
            or info != perforce.detect_p4_workspace(main)
            or tracked != perforce.inspect_p4_concrete_paths(main, list(tracked), raise_on_error=True)
            or mapped != perforce.resolve_p4_where_paths(main, specs, raise_on_error=True)
            or any(_local(main, n).stat().st_mode != mode for n, mode in modes.items())
            or any(_hash(_bytes(_local(main, n))) != digest for n, digest in image.items())
        ):
            raise ConflictError("P4 preflight drift")
        guard()
        if pending_cl:
            _pending(main, pending_cl, info)
        else:
            form = f"Change: new\n\nDescription:\n\tOh-Bros {row['item_id']}\n\nFiles:\n"
            match = re.search(r"(?m)^Change ([1-9][0-9]*) created\b", p4._command(main, "change", "-i", payload=form))
            if not match:
                raise ConflictError("unconfirmed pending CL")
            pending_cl = match[1]
        saved = {"fp": fp, "change": pending_cl, "files": {n: [actions[n], operations[n][1]] for n in names}}
        write_text_atomic(receipt, json.dumps(saved))
        created = []
        try:
            for name in names:
                if name not in opened and actions[name] == "edit":
                    p4._command(main, "edit", "-c", pending_cl, "./" + perforce.escape_p4_path(name))
                    created.append(name)
            with integrator._file_transaction(main, merged, operations, tmp / "backup"):
                for name in names:
                    if name not in opened and actions[name] != "edit":
                        args = ["delete", "-k"] if actions[name] == "delete" else ["add"]
                        p4._command(main, *args, "-c", pending_cl, "./" + perforce.escape_p4_path(name))
                        created.append(name)
                final = p4._opened(main)
                if any(
                    final.get(n) != (pending_cl, actions[n]) or _hash(_bytes(_local(main, n))) != operations[n][1]
                    for n in names
                ):
                    raise ConflictError("P4 delivery mismatch")
        except Exception:
            for name in reversed(created):
                if (
                    p4._opened(main).get(name) == (pending_cl, actions[name])
                    and _hash(_bytes(_local(main, name))) == image[name]
                ):
                    p4._command(main, "revert", "-k", "-c", pending_cl, "./" + perforce.escape_p4_path(name))
                    if name in modes:
                        _local(main, name).chmod(modes[name])
            raise
        return saved


def merge_handed_off_item(
    ledger: Ledger, item_id: str, *, expected_revision: int | None = None, pending_cl: str | None = None
) -> Row:
    row = _card(ledger, item_id)
    if row["state"] != "handed_off" or row["scope_released"]:
        raise ConflictError("expected unreleased handoff")
    if expected_revision is not None and expected_revision != row["revision"]:
        raise ConflictError("stale handoff")
    main = Path(row["norm_project_root"])
    root = owned_isolation(ledger, row)
    with (
        runtime_lock(ledger.db_path.parent, "finish-" + row["dispatch_token"]),
        _apply_mutex(ledger, main),
        _apply_mutex(ledger, root),
    ):
        runs = related_runs(ledger, row)
        if not all(_settled(ledger, row, r) for r in runs):
            raise ConflictError("unsettled Run or unapplied integrated task")
        fp = isolation_fingerprint(row)
        if fp == _initial(row):
            raise ConflictError("empty queue result")
        checked, reviewed = delivery_proofs(ledger, row, runs, fp)
        if not checked:
            row = verify_queue_item_isolation(ledger, item_id, expected_revision=row["revision"])
            checked, reviewed = delivery_proofs(ledger, row, runs, fp)
        if not (checked and reviewed):
            raise ConflictError("missing final verification or independent review")

        def guard() -> None:
            if (
                _card(ledger, item_id) != row
                or related_runs(ledger, row) != runs
                or not all(delivery_proofs(ledger, row, runs, fp))
                or isolation_fingerprint(row) != fp
            ):
                raise ConflictError("queue evidence changed during preflight")

        if row["base_fingerprint"].startswith("p4:"):
            receipt = _merge_p4(ledger, row, fp, pending_cl, guard)
        else:
            receipt = _merge_git(row, fp, guard)
        write_text_atomic(_runtime(ledger, row, "delivery"), json.dumps({**receipt, "fp": fp}))
        if isolation_fingerprint(row) != fp:
            raise ConflictError("isolation changed after delivery")
        with ledger._tx(immediate=True) as conn:
            if _item(conn, item_id) != row or _runs(conn, row, True) != runs:
                raise ConflictError("handoff changed after delivery")
            _release(conn, row, WorkspaceConditions())
        _wake(ledger)
        try:
            cleanup_isolation(ledger, row)
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
            ledger.enqueue_cleanup(str(root), "queue", "delivered isolation cleanup failed")
            receipt["cleanup_pending"] = True
        return receipt
