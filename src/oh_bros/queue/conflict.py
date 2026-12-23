"""Queue occupancy and CAS transitions. VCS probes always precede the write transaction."""

from __future__ import annotations

import json
import sqlite3
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from oh_bros.queue.prescan import (
    _GIT_OID,
    _IO_ERRORS,
    Measurement,
    _git,
    _git_dirty,
    _git_head,
    _local,
    _p4_changes,
    measure_isolation_scopes,
)
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, _queue_timestamp

Row = Mapping[str, Any]
_SIG = {"public_sig_write", "public_sig_read"}


def scopes_conflict(a: Row, b: Row, *, same_baseline: bool = True) -> bool:
    """Compare a single pair within a logical root. Signature keys are independent of caller paths."""
    left, right = a["scope_kind"], b["scope_kind"]
    if "whole_repo" in (left, right):
        return True
    same_file = a.get("relpath") == b.get("relpath")
    if "whole_file" in (left, right):
        return same_file
    if left in _SIG and right in _SIG:
        return "public_sig_write" in (left, right) and (
            not a.get("symbol_key") or not b.get("symbol_key") or a["symbol_key"] == b["symbol_key"]
        )
    if not same_file or left in _SIG or right in _SIG:
        return False
    if not same_baseline or any(s.get(k) is None for s in (a, b) for k in ("start_line", "end_line")):
        return True
    return max(a["start_line"], b["start_line"]) <= min(a["end_line"], b["end_line"])


def _ignored(item: Row) -> set[str]:
    try:
        ids = json.loads(item["ignored_blockers_json"])
    except ValueError:
        return set()
    return {i for i in ids if isinstance(i, str)} if isinstance(ids, list) else set()


def _item(conn: sqlite3.Connection, item_id: str, revision: int | None = None) -> dict[str, Any]:
    row = conn.execute("SELECT * FROM queue_items WHERE item_id=?", (item_id,)).fetchone()
    if row is None or (revision is not None and row["revision"] != revision):
        raise ConflictError(f"unknown or stale queue item {item_id}")
    return dict(row)


def _scopes(conn: sqlite3.Connection, item: Row) -> list[dict[str, Any]]:
    scopes = [dict(r) for r in conn.execute("SELECT * FROM queue_item_scopes WHERE item_id=?", (item["item_id"],))]
    # Unscanned candidates and in-flight cards cannot prove disjointness.
    if not scopes and item["state"] != "handed_off":
        return [{"scope_kind": "whole_repo"}]
    return scopes


def _active(conn: sqlite3.Connection, root: str) -> dict[str, tuple[str | None, list[dict[str, Any]]]]:
    rows = conn.execute(
        """SELECT * FROM queue_items WHERE norm_project_root=? AND
           (state='running' OR (state='handed_off' AND scope_released=0)) ORDER BY sort_key, item_id""", (root,),
    )
    return {r["item_id"]: (r["base_fingerprint"], _scopes(conn, dict(r))) for r in rows}


@dataclass(frozen=True)
class WorkspaceConditions:
    """Fresh observations from the workspace/bridge probes. None preserves an existing gate."""

    binding_available: bool | None = None
    dirty: bool | None = None


class _Recheck:
    def __init__(self, conn: sqlite3.Connection, root: str, conditions: WorkspaceConditions):
        self.conn = conn
        self.root = root
        self.conditions = conditions
        self.active = _active(conn, root)
        self.now = _queue_timestamp()

    def blockers(self, item: Row, *, include_ignored: bool = False) -> list[str]:
        ignored = set() if include_ignored else _ignored(item)
        scopes = _scopes(self.conn, item)
        return [
            other for other, (base, occupied) in self.active.items()
            if other != item["item_id"] and other not in ignored
            and any(scopes_conflict(a, b, same_baseline=bool(base and base == item["base_fingerprint"]))
                    for a in scopes for b in occupied)
        ]

    def reason(self, item: Row) -> str:
        previous = item["defer_reason"]
        bound, dirty = self.conditions.binding_available, self.conditions.dirty
        if bound is False or (bound is None and previous == "missing_project_binding"):
            return "missing_project_binding"
        if dirty or (dirty is None and previous == "waiting_dirty_workspace"):
            return "waiting_dirty_workspace"
        return "waiting_conflict" if self.blockers(item) else ""

    def locked(self, item: Row) -> bool:
        return bool(item["edit_lock_until"] and item["edit_lock_until"] > self.now)

    def update(self, item: Row, *, unlock: str | None = None) -> None:
        if unlock is not None:
            item = {**item, "ignored_blockers_json": json.dumps(sorted(_ignored(item) | {unlock}))}
        reason = self.reason(item)
        if unlock is None and reason == item["defer_reason"]:
            return
        changed = self.conn.execute(
            """UPDATE queue_items SET state=?, defer_reason=?, ignored_blockers_json=?,
               revision=revision+1, updated_at=? WHERE item_id=? AND revision=?
               AND state IN ('queued','deferred') AND defer_reason<>'manual_hold'
               AND (edit_lock_until IS NULL OR edit_lock_until<=?)""",
            ("deferred" if reason else "queued", reason, item["ignored_blockers_json"],
             self.now, item["item_id"], item["revision"], self.now),
        )
        if changed.rowcount != 1:
            raise ConflictError("candidate changed during recheck")

    def candidates(self, *, waiting_only: bool = False) -> None:
        rows = self.conn.execute(
            """SELECT * FROM queue_items WHERE norm_project_root=? AND state IN ('queued','deferred')
               AND defer_reason<>'manual_hold' AND (?=0 OR defer_reason='waiting_conflict')""",
            (self.root, waiting_only),
        ).fetchall()
        for row in rows:
            item = dict(row)
            if not self.locked(item):
                self.update(item)


def find_blockers(ledger: Ledger, item_id: str) -> list[str]:
    with ledger._tx() as conn:
        item = _item(conn, item_id)
        return _Recheck(conn, item["norm_project_root"], WorkspaceConditions()).blockers(item)


def recheck_candidates(
    ledger: Ledger, norm_project_root: str, *, conditions: WorkspaceConditions = WorkspaceConditions(),
) -> None:
    """Re-evaluate candidate reasons only. Pauses remain independent dispatch gates."""
    with ledger._tx(immediate=True) as conn:
        _Recheck(conn, norm_project_root, conditions).candidates()


def unlock_blocker(
    ledger: Ledger, item_id: str, blocker_id: str, *, expected_revision: int,
    conditions: WorkspaceConditions = WorkspaceConditions(),
) -> dict[str, Any]:
    """Remove one edge. Never edit the occupying card or grant a dispatch token."""
    with ledger._tx(immediate=True) as conn:
        item = _item(conn, item_id, expected_revision)
        check = _Recheck(conn, item["norm_project_root"], conditions)
        paused = conn.execute(
            """SELECT p.paused OR g.paused FROM queue_workspace_policies p, queue_global_config g
               WHERE p.norm_project_root=?""", (check.root,),
        ).fetchone()[0]
        if paused or check.locked(item) or item["defer_reason"] == "manual_hold" or item["state"] != "deferred":
            raise ConflictError("candidate paused, locked, on hold or not deferred")
        if blocker_id not in check.blockers(item, include_ignored=True):
            raise ConflictError("not a current conflict")
        check.update(item, unlock=blocker_id)
        return _item(conn, item_id)


def _release(conn: sqlite3.Connection, item: Row, conditions: WorkspaceConditions) -> None:
    result = conn.execute(
        """UPDATE queue_items SET scope_released=1, revision=revision+1, updated_at=?
           WHERE item_id=? AND revision=? AND state='handed_off' AND scope_released=0""",
        (_queue_timestamp(), item["item_id"], item["revision"]),
    )
    if result.rowcount != 1:
        raise ConflictError("expected an unreleased handoff")
    _Recheck(conn, item["norm_project_root"], conditions).candidates(waiting_only=True)


def release_scope(
    ledger: Ledger, item_id: str, *, expected_revision: int,
    conditions: WorkspaceConditions = WorkspaceConditions(),
) -> None:
    """Explicitly end occupancy and cleanup protection. This does not assert delivery."""
    with ledger._tx(immediate=True) as conn:
        _release(conn, _item(conn, item_id, expected_revision), conditions)


def refresh_isolation_scopes(
    ledger: Ledger, item_id: str, *, expected_revision: int, outcome: str | None = None,
    conditions: WorkspaceConditions = WorkspaceConditions(),
) -> Measurement:
    """Publish measured ranges with a classified handoff, or refresh a retained handoff."""
    item = ledger.get_queue_item(item_id)
    if not item or item["revision"] != expected_revision or not item["isolation_path"] or item["scope_released"]:
        raise ConflictError("missing or stale isolation")
    if item["state"] != ("running" if outcome else "handed_off"):
        raise ConflictError("unexpected state for isolation measurement")
    measured = measure_isolation_scopes(item["isolation_path"], item["base_fingerprint"] or "")
    with ledger._tx(immediate=True) as conn:
        current = _item(conn, item_id, expected_revision)
        if current != item:
            raise ConflictError("isolation changed during measurement")
        final = outcome or item["outcome"]
        result = conn.execute(
            """UPDATE queue_items SET state='handed_off', dispatch_phase='', dispatch_deadline=NULL,
               outcome=?, scope_released=?, revision=revision+1, updated_at=?
               WHERE item_id=? AND revision=? AND dispatch_gen=? AND requeue_requested=0
               AND (state='handed_off' OR (state='running' AND dispatch_phase='active'))""",
            (final, final == "interrupted" and measured.empty_diff, _queue_timestamp(),
             item_id, expected_revision, item["dispatch_gen"]),
        )
        if result.rowcount != 1:
            raise ConflictError("isolation no longer eligible for handoff")
        ledger._replace_queue_item_scopes_in_tx(conn, item_id, measured.scopes)
        _Recheck(conn, item["norm_project_root"], conditions).candidates()
    return measured


def baseline_includes_isolation(
    project_root: str | Path, isolation_path: str | Path, base_fingerprint: str,
) -> bool:
    """Require positive evidence for the entire current result, including adds and removals."""
    main, isolated = Path(project_root), Path(isolation_path)
    try:
        if not base_fingerprint or not main.is_dir() or main.samefile(isolated):
            return False
        if not (isolated / ".git").exists():
            found = False
            for change in _p4_changes(isolated, base_fingerprint):
                found = True
                path = _local(main, change.path)
                try:
                    actual = path.read_bytes()
                except FileNotFoundError:
                    actual = None
                if actual != change.new:
                    return False
            return found
        if not _GIT_OID.fullmatch(base_fingerprint):
            return False
        tip, head = _git_head(isolated), _git_head(main)
        if tip == base_fingerprint or _git_dirty(isolated):
            return False
        _git(isolated, "merge-base", "--is-ancestor", base_fingerprint, tip)
        _git(main, "merge-base", "--is-ancestor", base_fingerprint, head)
        if not _git(isolated, "diff", "--name-only", "-z", base_fingerprint, tip, "--"):
            return False
        try:
            _git(main, "merge-base", "--is-ancestor", tip, head)
        except subprocess.CalledProcessError:
            # A cherry-pick can have a different OID. Require a complete, nonempty
            # list, and never silently omit merge resolutions or already-shared commits.
            commits = set(_git(isolated, "rev-list", tip, "^" + head).splitlines())
            patches = _git(isolated, "cherry", head, tip, base_fingerprint).splitlines()
            if not commits or {b"- " + commit for commit in commits} != set(patches):
                return False
        return _git_head(main) == head and _git_head(isolated) == tip and not _git_dirty(isolated)
    except _IO_ERRORS:
        return False


def release_if_included(
    ledger: Ledger, item_id: str, *, expected_revision: int,
    conditions: WorkspaceConditions = WorkspaceConditions(),
) -> bool:
    item = ledger.get_queue_item(item_id)
    if not item or item["revision"] != expected_revision or item["state"] != "handed_off" or item["scope_released"]:
        raise ConflictError("expected a current unreleased handoff")
    policy = ledger.get_queue_workspace_policy(item["norm_project_root"])
    if not policy or not item["isolation_path"] or not baseline_includes_isolation(
        policy["project_root"], item["isolation_path"], item["base_fingerprint"],
    ):
        return False
    with ledger._tx(immediate=True) as conn:
        current = _item(conn, item_id, expected_revision)
        binding = conn.execute(
            "SELECT project_root FROM queue_workspace_policies WHERE norm_project_root=?", (item["norm_project_root"],),
        ).fetchone()
        if current != item or not binding or binding["project_root"] != policy["project_root"]:
            raise ConflictError("isolation or project binding changed during inclusion check")
        _release(conn, item, conditions)
    return True
