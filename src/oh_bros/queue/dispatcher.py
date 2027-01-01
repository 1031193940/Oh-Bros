"""Mission Queue. Publication lock -> short SQLite transaction. No RPC or VCS inside either."""

from __future__ import annotations

import difflib
import hashlib
import json
import os
import secrets
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from oh_bros.host_family import resolve_host_native_family
from oh_bros.paths import OhBrosPaths, load_yaml_file, resolve_paths
from oh_bros.quality.blind_review import compute_live_workspace_diff_sha256
from oh_bros.check_rules import collect_target_author_families, evaluate_reviewer_independence
from oh_bros.quality.review_pack_meta import has_delta_pack
from oh_bros.queue.ag_bridge import (
    Binding,
    BridgeError,
    ConversationService,
    NotFound,
    get_binding,
    publication,
    rebuild_running_flag,
    runtime_lock,
    validate_snapshot_pin,
)
from oh_bros.queue.conflict import WorkspaceConditions, _item, _Recheck, release_if_included
from oh_bros.queue.prescan import (
    PrescanResult,
    _git,
    _git_dirty,
    _git_head,
    _have_digest,
    _local,
    _p4_changes,
    _walk,
    measure_isolation_scopes,
    prescan_workspace_prompt,
)
from oh_bros.routing.ratchet import evaluate_release_gate_policy
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.checkpoint import load_runtime_checkpoint_readonly
from oh_bros.storage.mission_view import build_human_decisions_projection
from oh_bros.storage.sqlite_ledger import (
    ConflictError,
    Ledger,
    normalize_project_root,
    pid_is_alive,
    validate_run_id,
)
from oh_bros.workspace import integrator, perforce
from oh_bros.workspace.isolation import is_reparse_or_symlink, is_secret_filename
from oh_bros.workspace.project_root import WorkspaceRootInfo, resolve_workspace_root_info

Row = dict[str, Any]
Clock = Callable[[], datetime]
Host = Callable[[Binding], ConversationService]
_ERRORS = (OSError, ValueError, RuntimeError, subprocess.SubprocessError, sqlite3.Error)
_CANDIDATE = ("queued", "deferred")


def _now() -> datetime:
    return datetime.now(UTC)


def _iso(now: datetime, seconds: float = 0) -> str:
    return (now + timedelta(seconds=seconds)).astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _paths(ledger: Ledger) -> OhBrosPaths:
    data = ledger.db_path.parent
    return replace(resolve_paths(), db_path=ledger.db_path, data_dir=data, runs_dir=data / "runs")


def _card(ledger: Ledger, item_id: str) -> Row:
    row = ledger.get_queue_item(item_id)
    if not row:
        raise ConflictError("unknown queue item")
    return row


def _wake(ledger: Ledger) -> None:
    marker = ledger.db_path.parent / "runtime/queue.wake"
    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.touch()


def _window(ledger: Ledger, row: Row) -> Binding | None:
    """A replacement window for a different project cannot authoritatively report NotFound."""
    binding = get_binding(ledger.db_path.parent, row["norm_project_root"])
    marker = _runtime(ledger, row, "sent")
    if binding and marker.exists() and marker.read_text("utf-8") != binding.project_id:
        return None
    return binding


def _id() -> str:
    return "qi-" + secrets.token_hex(10)


def _insert(
    conn: sqlite3.Connection,
    root: str,
    prompt: str,
    hint: str,
    order: int,
    scan: PrescanResult,
    now: datetime,
    replaced: str | None = None,
    owner: str | None = None,
) -> Row:
    key = _id()
    conn.execute(
        """INSERT INTO queue_items(item_id,norm_project_root,prompt,subdir_hint,sort_key,base_fingerprint,
           created_at,updated_at,replaced_item_id,edit_owner,edit_lock_until) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
        (
            key,
            root,
            prompt,
            hint,
            order,
            scan.base_fingerprint,
            _iso(now),
            _iso(now),
            replaced,
            owner,
            _iso(now, 120) if owner else None,
        ),
    )
    Ledger._replace_queue_item_scopes_in_tx(conn, key, scan.scopes)
    return _item(conn, key)


def _evaluate(
    conn: sqlite3.Connection,
    row: Row,
    scan: PrescanResult,
    binding: Binding | None,
    now: datetime,
    *,
    force: bool = False,
) -> Row:
    root, key = row["norm_project_root"], row["item_id"]
    if row["base_fingerprint"] != scan.base_fingerprint or force:
        Ledger._replace_queue_item_scopes_in_tx(conn, key, scan.scopes)
    check = _Recheck(conn, root, WorkspaceConditions(bool(binding), scan.dirty or not scan.base_fingerprint))
    reason = (
        "manual_hold"
        if row["defer_reason"] == "manual_hold"
        else check.reason({**row, "base_fingerprint": scan.base_fingerprint})
    )
    if force or reason != row["defer_reason"] or scan.base_fingerprint != row["base_fingerprint"]:
        conn.execute(
            """UPDATE queue_items SET state=?,defer_reason=?,base_fingerprint=?,updated_at=?,revision=revision+1
               WHERE item_id=? AND revision=?""",
            ("deferred" if reason else "queued", reason, scan.base_fingerprint, _iso(now), key, row["revision"]),
        )
    conn.execute(
        "UPDATE queue_workspace_policies SET last_seen_head=? WHERE norm_project_root=?", (scan.base_fingerprint, root)
    )
    return _item(conn, key)


def resolve_queue_workspace(ledger: Ledger, project_root: str | Path) -> WorkspaceRootInfo:
    """One scheduling identity for enqueue, workspace controls and filtered pages."""
    info = resolve_workspace_root_info(project_root, ledger)
    # A Git subdirectory may resolve to the isolation worktree only after the VCS probe.
    if isolation := ledger.get_queue_item_for_isolation(info.project_root):
        norm = isolation["norm_project_root"]
        return WorkspaceRootInfo(Path(norm), norm, info.subdir_hint)
    return info


def enqueue_item(ledger: Ledger, project_root: str | Path, prompt: str, *, clock: Clock = _now) -> Row:
    if not prompt.strip():
        raise ValueError("empty prompt")
    info = resolve_queue_workspace(ledger, project_root)
    root, norm = info.project_root, info.norm_project_root
    scan = prescan_workspace_prompt(root, prompt, info.subdir_hint)
    config = root / ".oh-bros.yaml"
    staging = load_yaml_file(config).get("p4_staging_client") if config.is_file() else None
    binding = get_binding(ledger.db_path.parent, norm)
    with ledger._tx(immediate=True) as conn:
        now = clock()
        conn.execute(
            """INSERT INTO queue_workspace_policies(norm_project_root,project_root,p4_staging_client,updated_at)
               VALUES(?,?,?,?) ON CONFLICT(norm_project_root) DO UPDATE SET
               project_root=excluded.project_root,
               p4_staging_client=COALESCE(queue_workspace_policies.p4_staging_client,excluded.p4_staging_client)""",
            (norm, str(root), staging, _iso(now)),
        )
        order = conn.execute("SELECT COALESCE(MAX(sort_key),0)+1024 FROM queue_items").fetchone()[0]
        row = _insert(conn, norm, prompt, info.subdir_hint, order, scan, now)
        row = _evaluate(conn, row, scan, binding, now)
    _wake(ledger)
    return row


def mutate_candidate(
    ledger: Ledger,
    item_id: str,
    action: str,
    *,
    expected_revision: int,
    owner: str = "",
    ttl: int = 120,
    prompt: str = "",
    before_id: str | None = None,
    clock: Clock = _now,
) -> Row:
    """Move before another card (None = end). All edits, including lock renewal, advance revision."""
    old = _card(ledger, item_id)
    if old["revision"] != expected_revision or old["state"] not in _CANDIDATE:
        raise ConflictError("stale candidate")
    root = old["norm_project_root"]
    scan = None
    if action in ("save", "unhold"):
        if action == "save" and not prompt.strip():
            raise ValueError("empty prompt")
        scan = prescan_workspace_prompt(root, prompt if action == "save" else old["prompt"], old["subdir_hint"])
    with ledger._tx(immediate=True) as conn:
        row = _item(conn, item_id, expected_revision)
        now = clock()
        locked = (row["edit_lock_until"] or "") > _iso(now)
        if action in ("renew", "save", "release"):
            if not locked or not owner or owner != row["edit_owner"]:
                raise ConflictError("edit lease lost")
        elif locked:
            raise ConflictError("candidate locked")
        if action in ("acquire", "renew"):
            if not owner.strip() or ttl <= 0:
                raise ValueError("invalid edit lease")
            row.update(edit_owner=owner, edit_lock_until=_iso(now, ttl))
        elif action in ("release", "save"):
            row.update(edit_owner=None, edit_lock_until=None)
            if action == "save":
                row.update(prompt=prompt, ignored_blockers_json="[]")
        elif action == "hold":
            row.update(state="deferred", defer_reason="manual_hold")
        elif action in ("delete", "unhold"):
            row.update(state="deleted" if action == "delete" else "queued", defer_reason="")
        elif action in ("move", "top"):
            ordered = list(
                conn.execute(
                    """SELECT item_id,sort_key FROM queue_items WHERE state IN ('queued','deferred')
                   AND item_id<>? ORDER BY sort_key,item_id""",
                    (item_id,),
                )
            )
            ids = [r[0] for r in ordered]
            index = 0 if action == "top" else (ids.index(before_id) if before_id else len(ids))
            ids.insert(index, item_id)
            for pos, key in enumerate(ids, 1):
                if key == item_id:
                    row["sort_key"] = pos * 1024
                else:
                    conn.execute(
                        """UPDATE queue_items SET sort_key=?,revision=revision+1,updated_at=?
                                    WHERE item_id=? AND sort_key<>?""",
                        (pos * 1024, _iso(now), key, pos * 1024),
                    )
        else:
            raise ValueError("unknown candidate action")
        conn.execute(
            """UPDATE queue_items SET state=:state,defer_reason=:defer_reason,prompt=:prompt,
               edit_owner=:edit_owner,edit_lock_until=:edit_lock_until,sort_key=:sort_key,
               ignored_blockers_json=:ignored_blockers_json,updated_at=:now,revision=revision+1
               WHERE item_id=:item_id AND revision=:revision""",
            {**row, "now": _iso(now)},
        )
        row = _item(conn, item_id)
        if scan:
            row = _evaluate(conn, row, scan, get_binding(ledger.db_path.parent, root), now, force=True)
    _wake(ledger)
    return row


def configure_queue(
    ledger: Ledger,
    *,
    expected_revision: str,
    paused: bool | None = None,
    max_concurrent: int | None = None,
    norm_project_root: str | None = None,
    p4_staging_client: str | None = None,
) -> Row:
    if p4_staging_client is not None and (not norm_project_root or not p4_staging_client.strip()):
        raise ValueError("p4_staging_client requires a workspace and a client name")
    if max_concurrent is not None and (norm_project_root or max_concurrent not in (1, 2)):
        raise ValueError("global max_concurrent must be 1 or 2")
    stamp = _iso(max(_now(), datetime.fromisoformat(expected_revision) + timedelta(milliseconds=1)))
    with ledger._tx(immediate=True) as conn:
        if norm_project_root:
            cur = conn.execute(
                """UPDATE queue_workspace_policies SET paused=COALESCE(?,paused),
                          p4_staging_client=COALESCE(?,p4_staging_client),updated_at=?
                   WHERE norm_project_root=? AND updated_at=?""",
                (paused, p4_staging_client, stamp, norm_project_root, expected_revision),
            )
        else:
            cur = conn.execute(
                """UPDATE queue_global_config SET paused=COALESCE(?,paused),
                                  max_concurrent=COALESCE(?,max_concurrent),updated_at=? WHERE updated_at=?""",
                (paused, max_concurrent, stamp, expected_revision),
            )
        if not cur.rowcount:
            raise ConflictError("stale queue configuration")
    _wake(ledger)
    return (
        (ledger.get_queue_workspace_policy(norm_project_root) or {})
        if norm_project_root
        else ledger.get_queue_global_config()
    )


def _location(ledger: Ledger, row: Row) -> tuple[Path, str]:
    key = validate_run_id(row["item_id"])
    p4 = (row["base_fingerprint"] or "").startswith("p4:")
    data = ledger.db_path.parent.resolve()
    path = data / ("queue_snapshots" if p4 else "queue_worktrees") / key
    main = Path(row["norm_project_root"])
    if (
        not main.is_absolute()
        or normalize_project_root(main) != row["norm_project_root"]
        or path.resolve() != path
        or path.is_relative_to(main)
        or main.is_relative_to(path)
        or ".oh-bros-wt" in path.parts
        or is_reparse_or_symlink(path.parent)
    ):
        raise ConflictError("unsafe queue isolation path")
    return path, str(path / "base_manifest.json") if p4 else f"oh-bros/queue/{key}"


def owned_isolation(ledger: Ledger, row: Row) -> Path:
    path, ref = _location(ledger, row)
    if normalize_project_root(path) != row["isolation_path"] or ref != row["isolation_ref"]:
        raise ConflictError("wrong isolation owner")
    if not row["base_fingerprint"].startswith("p4:") and any(
        os.environ.get(k) for k in ("GIT_DIR", "GIT_INDEX_FILE", "GIT_COMMON_DIR", "GIT_WORK_TREE")
    ):
        raise ConflictError("ambient Git overrides are not allowed for queue delivery")
    return path


def _p4_snapshot(main: Path, path: Path, base: str) -> None:
    info = perforce.detect_p4_workspace(main)
    if (
        not info.client_name
        or not info.client_root
        or normalize_project_root(info.client_root) != normalize_project_root(main)
    ):
        raise ValueError("unknown P4 client")
    result = perforce._run_p4(main, ["-ztag", "have", "..."], timeout=30)
    if result.returncode or result.stderr.strip():
        raise ValueError("cannot list P4 baseline")
    files, have = [], []
    for rec in perforce.parse_ztag_records(result.stdout):
        rel = perforce.safe_p4_rel_path(main, main, Path(rec.get("path") or rec["clientFile"]))
        if not rel or rel.split("/")[0] in {".baseline", "base_manifest.json"}:
            raise ValueError("invalid P4 path")
        depot, rev = rec["depotFile"], rec["haveRev"]
        have.append((rel, depot, rev))
        raw = _local(main, rel).read_bytes()
        copy = ".baseline/" + rel
        for name in (rel, copy):
            dest = _local(path, name)
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(raw)
        dest.chmod(0o400)
        files.append(
            dict(
                relpath=rel,
                depotFile=depot,
                haveRev=rev,
                depot_path=depot,
                have_rev=rev,
                sha256=hashlib.sha256(raw).hexdigest(),
                base_copy=copy,
            )
        )
    if _have_digest(have) != base:
        raise ConflictError("P4 baseline moved")
    manifest = path / "base_manifest.json"
    write_text_atomic(manifest, json.dumps({"source_client": info.client_name, "files": files}))
    manifest.chmod(0o400)
    list(_p4_changes(path, base))


def allocate_isolation(ledger: Ledger, row: Row) -> None:
    path, main = owned_isolation(ledger, row), Path(row["norm_project_root"])
    base = row["base_fingerprint"]
    if path.exists():
        raise ConflictError("occupied isolation path")
    if base.startswith("p4:"):
        path.mkdir(parents=True)
        try:
            _p4_snapshot(main, path, base)
        except Exception:
            cleanup_isolation(ledger, row)
            raise
    else:
        if _git_head(main) != base or _git_dirty(main):
            raise ConflictError("Git baseline moved")
        _git(main, "worktree", "add", "-b", row["isolation_ref"], str(path), base)
        if _git_head(path) != base or _git_dirty(path):
            raise ConflictError("worktree did not match baseline")


def cleanup_isolation(ledger: Ledger, row: Row) -> None:
    path = owned_isolation(ledger, row)
    if not path.exists():
        return
    main = Path(row["norm_project_root"])
    if row["base_fingerprint"].startswith("p4:"):
        for name in _walk(path):
            file = _local(path, name)
            if file.stat().st_nlink != 1:
                raise ConflictError("shared snapshot entry")
            if os.name == "nt":
                file.chmod(0o600)
        shutil.rmtree(path)
    else:
        if _git(path, "branch", "--show-current").decode().strip() != row["isolation_ref"]:
            raise ConflictError("worktree ownership changed")
        _git(main, "worktree", "remove", "--force", str(path))
    # Keep the branch as a durable delivery reference.


def _available(conn: sqlite3.Connection, stamp: str) -> sqlite3.Row | None:
    return conn.execute(
        """SELECT q.* FROM queue_items q JOIN queue_workspace_policies p USING(norm_project_root)
           CROSS JOIN queue_global_config g WHERE q.state='queued' AND g.paused=0 AND p.paused=0
           AND COALESCE(g.cooldown_until,'')<=? AND COALESCE(q.edit_lock_until,'')<=?
           AND (SELECT COUNT(*) FROM queue_items WHERE state='running')<g.max_concurrent
           ORDER BY sort_key,item_id LIMIT 1""",
        (stamp, stamp),
    ).fetchone()


def _scan(row: Row) -> PrescanResult:
    return prescan_workspace_prompt(row["norm_project_root"], row["prompt"], row["subdir_hint"])


def recheck_workspaces(ledger: Ledger, *, clock: Clock = _now) -> None:
    data = ledger.db_path.parent
    rows = ledger.list_queue_items()
    roots = {r["norm_project_root"] for r in rows if r["state"] in _CANDIDATE}
    for row in rows:
        root = row["norm_project_root"]
        if root not in roots:
            continue
        if row["state"] == "handed_off" and not row["scope_released"]:
            try:
                release_if_included(ledger, row["item_id"], expected_revision=row["revision"])
            except ConflictError:
                pass
        if (
            row["state"] not in _CANDIDATE
            or row["defer_reason"] == "manual_hold"
            or (row["edit_lock_until"] or "") > _iso(clock())
        ):
            continue
        scan = _scan(row)
        with ledger._tx(immediate=True) as conn:
            if _item(conn, row["item_id"]) == row:
                _evaluate(conn, row, scan, get_binding(data, root), clock())


def claim_next(ledger: Ledger, *, clock: Clock = _now) -> Row | None:
    data = ledger.db_path.parent
    while True:
        with ledger._tx() as conn:
            found = _available(conn, _iso(clock()))
        if found is None:
            return None
        row = dict(found)
        root = row["norm_project_root"]
        binding, scan = get_binding(data, root), _scan(row)
        path, ref = _location(ledger, {**row, "base_fingerprint": scan.base_fingerprint})
        with publication(ledger, acquiring=True) as conn:
            now = clock()
            current = _available(conn, _iso(now))
            if current is None or dict(current) != row or binding != get_binding(data, root):
                continue
            row = _evaluate(conn, row, scan, binding, now)
            if row["state"] != "queued":
                continue
            token = "dt-" + secrets.token_hex(8)
            while conn.execute("SELECT 1 FROM queue_items WHERE dispatch_token=?", (token,)).fetchone():
                token = "dt-" + secrets.token_hex(8)
            cur = conn.execute(
                """UPDATE queue_items SET state='running',dispatch_phase='creating',dispatch_token=?,
                   dispatch_gen=dispatch_gen+1,dispatch_deadline=?,isolation_path=?,isolation_ref=?,
                   edit_owner=NULL,edit_lock_until=NULL,revision=revision+1,updated_at=?
                   WHERE item_id=? AND revision=? AND state='queued' AND COALESCE(edit_lock_until,'')<=?""",
                (
                    token,
                    _iso(now, 45),
                    normalize_project_root(path),
                    ref,
                    _iso(now),
                    row["item_id"],
                    row["revision"],
                    _iso(now),
                ),
            )
            if cur.rowcount != 1:
                raise ConflictError("claim lost")
            return _item(conn, row["item_id"])


def bind_running_conversation(
    ledger: Ledger,
    item_id: str,
    dispatch_gen: int,
    dispatch_token: str,
    norm_project_root: str,
    conversation_id: str,
    *,
    clock: Clock = _now,
) -> bool:
    if not conversation_id.strip():
        return False
    with publication(ledger, acquiring=True) as conn:
        current = _item(conn, item_id)
        if (
            current["state"] != "running"
            or current["dispatch_gen"] != dispatch_gen
            or current["dispatch_token"] != dispatch_token
            or current["norm_project_root"] != norm_project_root
        ):
            return False
        if current["dispatch_phase"] == "active":
            return current["conversation_id"] == conversation_id
        if conn.execute("SELECT 1 FROM queue_items WHERE conversation_id=?", (conversation_id,)).fetchone():
            return False
        conn.execute(
            """UPDATE queue_items SET conversation_id=?,dispatch_phase='active',dispatch_deadline=NULL,
               revision=revision+1,updated_at=? WHERE item_id=? AND dispatch_phase='creating'""",
            (conversation_id, _iso(clock()), item_id),
        )
        conn.execute(
            """UPDATE runs SET owner_conversation_id=? WHERE origin_kind='queue' AND queue_item_id=?
               AND queue_dispatch_gen=? AND owner_conversation_id=''""",
            (conversation_id, item_id, dispatch_gen),
        )
        return True


def _bind(ledger: Ledger, row: Row, root_id: str, clock: Clock) -> bool:
    return bind_running_conversation(
        ledger,
        row["item_id"],
        row["dispatch_gen"],
        row["dispatch_token"],
        row["norm_project_root"],
        root_id,
        clock=clock,
    )


def _tags(row: Row) -> list[str]:
    return ["oh-bros-dispatch", "item:" + row["item_id"], "dt:" + row["dispatch_token"]]


def _envelope(row: Row) -> str:
    return (
        f"[oh-bros-dispatch item_id={row['item_id']} dispatch_token={row['dispatch_token']} "
        f"dispatch_gen={row['dispatch_gen']}]"
    )


def _prompt(row: Row) -> str:
    return (
        f"{_envelope(row)}\nproject_root={row['norm_project_root']} isolation_path={row['isolation_path']} "
        f"isolation_ref={row['isolation_ref']}\n开发和验证均在上述隔离空间，建单工具的 project_root 必须传 "
        f"isolation_path。禁止改主目录。后续继续修改时默认沿用此处。\n{row['prompt']}"
    )


def _title(row: Row, label: str) -> str:
    return f"[{label}] " + " ".join(row["prompt"].split())[:60]


def _runtime(ledger: Ledger, row: Row, kind: str) -> Path:
    return ledger.db_path.parent / "runtime" / f"{validate_run_id(row['item_id'])}.{row['dispatch_gen']}.{kind}"


def _cool(ledger: Ledger, clock: Clock, reason: str) -> None:
    ledger.update_queue_global_config(cooldown_until=_iso(clock(), 15), cooldown_reason=reason)


def _replace(ledger: Ledger, row: Row, clock: Clock, owner: str | None = None) -> Row:
    key = row["item_id"]
    scan = _scan(row)
    with publication(ledger) as conn:
        now = clock()
        current = _item(conn, key)
        if current["state"] == "deleted":
            return dict(conn.execute("SELECT * FROM queue_items WHERE replaced_item_id=?", (key,)).fetchone())
        cur = conn.execute(
            """UPDATE queue_items SET state='deleted',dispatch_gen=dispatch_gen+1,dispatch_phase='',
               dispatch_deadline=NULL,requeue_requested=0,revision=revision+1,updated_at=?
               WHERE item_id=? AND state='running' AND dispatch_gen=? AND dispatch_phase=? AND requeue_requested=?""",
            (_iso(now), key, row["dispatch_gen"], "active" if owner else "creating", bool(owner)),
        )
        if cur.rowcount != 1:
            raise ConflictError("replacement lost")
        new = _insert(
            conn, row["norm_project_root"], row["prompt"], row["subdir_hint"], row["sort_key"], scan, now, key, owner
        )
    _wake(ledger)
    try:
        if owner or (_runtime(ledger, row, "allocated").exists() and isolation_fingerprint(row) == _initial(row)):
            cleanup_isolation(ledger, row)
    except _ERRORS:
        ledger.enqueue_cleanup(row["isolation_path"], "queue", "replacement cleanup failed")
    return new


def dispatch_next(
    ledger: Ledger,
    *,
    host: Host = ConversationService,
    clock: Clock = _now,
    lease_valid: Callable[[], bool] = lambda: True,
) -> Row | None:
    row = claim_next(ledger, clock=clock)
    if not row:
        return None
    key, data = row["item_id"], ledger.db_path.parent
    with runtime_lock(data, "send-" + row["dispatch_token"]):
        if _card(ledger, key) != row:
            return _card(ledger, key)
        binding = get_binding(data, row["norm_project_root"])
        try:
            if not binding:
                return _replace(ledger, row, clock)
            allocate_isolation(ledger, row)
            pin = row["base_fingerprint"]
            if pin.startswith("p4:"):
                pin = hashlib.sha256(Path(row["isolation_ref"]).read_bytes()).hexdigest()
            write_text_atomic(_runtime(ledger, row, "allocated"), pin)
            scan = _scan(row)
            if scan.dirty or scan.base_fingerprint != row["base_fingerprint"]:
                raise ConflictError("baseline moved")
        except (*_ERRORS, KeyError):
            _cool(ledger, clock, "allocation_failed")
            return _replace(ledger, row, clock)
        if not lease_valid() or _card(ledger, key) != row:
            return _card(ledger, key)
        fresh = get_binding(data, row["norm_project_root"])
        if not fresh or replace(fresh, updated_at=binding.updated_at) != binding:
            return _replace(ledger, row, clock)
        # Persist before sending. A crash after this line can never justify resending this generation.
        write_text_atomic(_runtime(ledger, row, "sent"), binding.project_id)
        try:
            root_id = host(binding).create(_title(row, "首轮运行中"), _tags(row), _prompt(row))
            if not _bind(ledger, row, root_id, clock) and _card(ledger, key)["state"] == "running":
                _cool(ledger, clock, "identity_conflict")
        except (BridgeError, OSError):
            _cool(ledger, clock, "create_unknown")
    return _card(ledger, key)


def reconcile_creating(
    ledger: Ledger,
    item_id: str,
    *,
    clock: Clock = _now,
    host: Host = ConversationService,
    force: bool = False,
    creation_finished: Callable[[Row], bool] | None = None,
) -> Row:
    row = _card(ledger, item_id)
    if row["dispatch_phase"] != "creating" or (not force and row["dispatch_deadline"] > _iso(clock())):
        return row
    data = ledger.db_path.parent
    with runtime_lock(data, "send-" + row["dispatch_token"], timeout=0):
        row = _card(ledger, item_id)
        if row["dispatch_phase"] != "creating":
            return row
        marker = _runtime(ledger, row, "sent")
        binding = _window(ledger, row)
        if not binding:
            return row
        try:
            service = host(binding)
            matches = []
            for result in service.list_conversations(_tags(row)):
                if (
                    not set(_tags(row)).issubset(result.get("tags", []))
                    or result.get("projectId", binding.project_id) != binding.project_id
                ):
                    raise BridgeError("inconsistent host search")
                cid = result["id"]
                prompt = (result if "prompt" in result else service.get(cid))["prompt"]
                if prompt[0]["text"].splitlines()[0] != _envelope(row):
                    raise BridgeError("untrusted envelope")
                matches.append(cid)
            if len(matches) == 1 and _bind(ledger, row, matches[0], clock):
                return _card(ledger, item_id)
            if not matches and (not marker.exists() or (creation_finished and creation_finished(row))):
                return _replace(ledger, row, clock)
        except (BridgeError, OSError, KeyError, TypeError, IndexError, AttributeError):
            pass
        _cool(ledger, clock, "creation_not_confirmed")
        return _card(ledger, item_id)


def _cancel_children(ledger: Ledger, row: Row) -> bool:
    # Cancelling the Run prevents both new claims and heartbeats. Never infer process exit from intent.
    with ledger._tx(immediate=True) as conn:
        stopped = True
        for run in conn.execute(
            "SELECT run_id FROM runs WHERE origin_kind='queue' AND queue_item_id=? AND queue_dispatch_gen=?",
            (row["item_id"], row["dispatch_gen"]),
        ).fetchall():
            rid = run["run_id"]
            conn.execute("UPDATE runs SET status='cancelled' WHERE run_id=?", (rid,))
            conn.execute(
                """UPDATE tasks SET state='cancelled',revision=revision+1,updated_at=?
                            WHERE run_id=? AND state IN ('prepared','queued')""",
                (_iso(_now()), rid),
            )
            conn.execute("DELETE FROM lease_queue WHERE task_id IN (SELECT task_id FROM tasks WHERE run_id=?)", (rid,))
            if conn.execute(
                """SELECT 1 FROM tasks t LEFT JOIN leases l ON l.task_id=t.task_id
                               WHERE t.run_id=? AND (t.state='running' OR l.slot_id IS NOT NULL)""",
                (rid,),
            ).fetchone():
                stopped = False
        return stopped


def delete_and_requeue_running_item(
    ledger: Ledger,
    item_id: str,
    *,
    expected_revision: int,
    owner: str,
    host: Host = ConversationService,
    clock: Clock = _now,
    cancel_children: Callable[[Ledger, Row], bool] | None = None,
) -> Row:
    if not owner.strip():
        raise ValueError("edit owner required")
    row = _card(ledger, item_id)
    if row["state"] == "deleted":
        with ledger._tx() as conn:
            copy = conn.execute("SELECT * FROM queue_items WHERE replaced_item_id=?", (item_id,)).fetchone()
            if copy:
                return dict(copy)
    if row["state"] != "running" or row["revision"] != expected_revision:
        raise ConflictError("stale requeue request")
    if row["dispatch_phase"] == "creating":
        row = reconcile_creating(ledger, item_id, host=host, clock=clock, force=True)
        if row["item_id"] != item_id or row["dispatch_phase"] != "active":
            return row
    data = ledger.db_path.parent
    with runtime_lock(data, "finish-" + row["dispatch_token"]):
        intent = _runtime(ledger, row, "owner")
        if not row["requeue_requested"]:
            write_text_atomic(intent, owner)
            with ledger._tx(immediate=True) as conn:
                if not conn.execute(
                    """UPDATE queue_items SET requeue_requested=1,revision=revision+1,updated_at=?
                       WHERE item_id=? AND state='running' AND dispatch_phase='active' AND revision=? AND dispatch_gen=?""",
                    (_iso(clock()), item_id, row["revision"], row["dispatch_gen"]),
                ).rowcount:
                    raise ConflictError("handoff already won")
        row = _card(ledger, item_id)
        if row["state"] != "running" or not row["requeue_requested"]:
            raise ConflictError("requeue intent lost")
        binding = _window(ledger, row)
        if (cancel_children and not cancel_children(ledger, row)) or not _cancel_children(ledger, row) or not binding:
            return row
        service, cid = host(binding), row["conversation_id"]
        try:
            try:
                service.get(cid)
            except NotFound:
                pass
            else:
                try:
                    service.delete(cid)
                except NotFound:
                    pass
                try:
                    service.get(cid)
                    return row
                except NotFound:
                    pass
        except (OSError, BridgeError):
            return row
        return _replace(ledger, row, clock, intent.read_text("utf-8") if intent.exists() else owner)


# Tree identities intentionally ignore Git commit ancestry. A local commit must not hide a direct edit.
def _git_tree(path: Path, ref: str) -> str:
    return _git(path, "rev-parse", "--verify", ref + "^{tree}").decode().strip()


def live_tree(path: Path) -> str:
    """Stage in a disposable index only, preserving the user's real index and HEAD."""
    with TemporaryDirectory() as tmp:
        env = dict(os.environ, GIT_INDEX_FILE=str(Path(tmp) / "queue-index"))
        for args in (["read-tree", "HEAD"], ["add", "-A", "--", "."], ["write-tree"]):
            result = subprocess.run(
                ["git", *args],
                cwd=path,
                env=env,
                check=True,
                capture_output=True,
                timeout=60,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        return result.stdout.decode().strip()


def _digest(files: dict[str, str]) -> str:
    return hashlib.sha256(json.dumps(files, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _snapshot_files(root: Path) -> dict[str, str]:
    if not root.is_dir():
        raise ValueError("missing snapshot")
    return {
        rel: hashlib.sha256(_local(root, rel).read_bytes()).hexdigest()
        for rel in _walk(root)
        if rel != "base_manifest.json" and not rel.startswith(".baseline/")
    }


def _originals(row: Row) -> dict[str, str]:
    path = Path(row["isolation_path"])
    validate_snapshot_pin(path, row)
    list(_p4_changes(path, row["base_fingerprint"]))
    files = json.loads((path / "base_manifest.json").read_bytes())["files"]
    return {e["relpath"]: e["sha256"] for e in files if e.get("exists", True)}


def isolation_fingerprint(row: Row) -> str:
    path = Path(row["isolation_path"])
    if row["base_fingerprint"].startswith("p4:"):
        _originals(row)
        return _digest(_snapshot_files(path))
    return live_tree(path)


def _initial(row: Row) -> str:
    if row["base_fingerprint"].startswith("p4:"):
        return _digest(_originals(row))
    return _git_tree(Path(row["isolation_path"]), row["base_fingerprint"])


def _runs(conn: sqlite3.Connection, row: Row, interactive: bool) -> list[Row]:
    records = conn.execute(
        """SELECT *, COALESCE((SELECT max(seq) FROM context_changes
                               WHERE run_id=runs.run_id AND change_kind='run_applied'), 0) AS applied_seq
           FROM runs WHERE (origin_kind='queue' AND queue_item_id=? AND queue_dispatch_gen=?)
           OR (? AND origin_kind='interactive' AND norm_project_root=?) ORDER BY created_at,rowid""",
        (row["item_id"], row["dispatch_gen"], interactive, row["isolation_path"]),
    ).fetchall()
    runs = []
    for record in records:
        run = dict(record)
        # Decisions bump updated_at without executing another review.
        run["tasks"] = [dict(t) for t in conn.execute(
            """SELECT rowid AS row_seq, *, COALESCE((SELECT max(seq) FROM context_changes
                   WHERE entity_kind='task' AND entity_id=tasks.task_id
                   AND (change_kind LIKE 'attempt_%' OR change_kind IN ('task_claimed', 'task_prepared'))), 0) AS task_seq
               FROM tasks WHERE run_id=? ORDER BY rowid""", (run["run_id"],),
        )]
        for table in ("integration_verifications", "finding_adjudications"):
            run[table] = [
                dict(t) for t in conn.execute(f"SELECT * FROM {table} WHERE run_id=? ORDER BY rowid", (run["run_id"],))
            ]
        runs.append(run)
    return runs


def related_runs(ledger: Ledger, row: Row) -> list[Row]:
    with ledger._tx() as conn:
        return _runs(conn, row, row["state"] == "handed_off")


def _access(task: Row) -> str:
    return str(json.loads(task["brief_json"]).get("access", ""))


def _observed(task: Row) -> Row:
    obs = json.loads(task["result_json"] or "{}").get("observed")
    return obs if isinstance(obs, dict) else {}


def _writer(run: Row) -> bool:
    return any(t["integrated"] and _access(t) == "write" for t in run["tasks"])


def _allowed(task: Row) -> bool:
    state, access = task["state"], _access(task)
    if access not in ("write", "read_only"):
        return False
    if state in ("accepted", "cancelled", "superseded"):
        return True
    return access == "read_only" and (
        state == "findings_logged"
        or (
            state == "succeeded"
            and (task["role"] != "verify_review" or _observed(task).get("review_verdict") == "pass")
        )
    )


def _run_dir(ledger: Ledger, run: Row) -> Path:
    return ledger.db_path.parent / "runs" / validate_run_id(run["run_id"])


def _settled(ledger: Ledger, row: Row, run: Row, *, before_apply: bool = False) -> bool:
    if normalize_project_root(run["project_root"]) != row["isolation_path"] or not all(map(_allowed, run["tasks"])):
        return False
    directory = _run_dir(ledger, run)
    checkpoint = load_runtime_checkpoint_readonly(directory)
    if checkpoint is None and (directory / "runtime_state.json").exists():
        return False
    if build_human_decisions_projection(run=run, tasks=run["tasks"], runtime_checkpoint=checkpoint)[
        "pending_human_decisions"
    ]:
        return False
    return before_apply or not _writer(run) or run["applied_state"] in ("applied", "rolled_back")


def _evidence(ledger: Ledger, run: Row) -> Row:
    return integrator.collect_release_gate_evidence(run, _run_dir(ledger, run), ledger)


def _review_approved(proof: Row) -> bool:
    if not proof.get("review_task_id") or proof.get("active_failures") or proof.get("review_pending") is not None:
        return False
    if "review_verdicts" not in proof and "delivered_review_families" not in proof:
        return True
    return bool(evaluate_release_gate_policy(proof)["review_ok"])


def _auto_apply(ledger: Ledger, row: Row, runs: list[Row]) -> None:
    writers = [r for r in runs if _writer(r)]
    if not writers or any(r["applied_state"] != "applied" for r in writers[:-1]):
        return
    latest = writers[-1]
    if latest["applied_state"] != "unapplied" or not _settled(ledger, row, latest, before_apply=True):
        return
    root = owned_isolation(ledger, row)
    if latest["base_commit"] and (_git_dirty(root) or _git_head(root) != latest["base_commit"]):
        return
    proof = _evidence(ledger, latest)
    if (
        not _review_approved(proof)
        or not proof["proof_ok"]
        or proof.get("verification_deferred")
        or _card(ledger, row["item_id"]) != row
        or runs != related_runs(ledger, row)
    ):
        return
    integrator.apply_run_to_main(
        latest["run_id"],
        mode="apply",
        ledger=ledger,
        paths=_paths(ledger),
        expected_state_id=proof["state_id"],
        expected_spec_digest=proof["spec_digest"],
    )


def _lines(old: bytes, new: bytes) -> int:
    if b"\0" in old or b"\0" in new:
        return 51
    matcher = difflib.SequenceMatcher(
        None, old.decode().splitlines(True), new.decode().splitlines(True), autojunk=False
    )
    return sum(j - i + end - start for op, i, j, start, end in matcher.get_opcodes() if op != "equal")


@dataclass(frozen=True)
class ReviewedBaseline:
    fingerprint: str
    run_id: str = ""
    checked: bool = False
    continuous: bool = True
    # Snapshot paths -> SHA-256. Git callers can inspect the tree directly by its object ID.
    files: dict[str, str] | None = None
    exempt_path: str = ""
    exempt_lines: int = 0
    snapshot: Path | None = None
    superseded_runs: frozenset[str] = frozenset()
    applied_runs: frozenset[str] = frozenset()
    stop_index: int = 0


def _small_delta(row: Row, baseline: ReviewedBaseline, target: str, path: Path) -> tuple[str, int] | None:
    if "/bros-bugfix" in row["prompt"].casefold():
        return None
    if baseline.files is None:
        iso = Path(row["isolation_path"])
        entries = _git(iso, "diff", "--numstat", "-z", "--no-renames", baseline.fingerprint, target, "--").split(b"\0")
        if len(entries) != 2:
            return None
        add, remove, name = entries[0].decode().split("\t", 2)
        if not add.isdigit() or not remove.isdigit():
            return None
        count = int(add) + int(remove)
    else:
        current = _snapshot_files(path)
        changed = [n for n in baseline.files.keys() | current.keys() if baseline.files.get(n) != current.get(n)]
        if len(changed) != 1:
            return None
        name = changed[0]
        old = b""
        if name in baseline.files:
            copy = _local(baseline.snapshot or Path(row["isolation_path"]) / ".baseline", name)
            if not copy.exists() or hashlib.sha256(copy.read_bytes()).hexdigest() != baseline.files[name]:
                return None
            old = copy.read_bytes()
        count = _lines(old, _local(path, name).read_bytes() if name in current else b"")
    if any(is_secret_filename(part) for part in Path(name).parts) or (
        baseline.exempt_path and name != baseline.exempt_path
    ):
        return None
    count += baseline.exempt_lines
    return (name, count) if 0 < count <= 50 else None


def record_stop_evidence(
    ledger: Ledger, item_id: str, dispatch_gen: int, conversation_id: str, *, normal_allow: bool, turn: str
) -> None:
    """Hook-only. Persist reasons outside the editable isolation, including forced/offline denials."""
    row = _card(ledger, item_id)
    if (
        row["dispatch_gen"] != dispatch_gen
        or row["conversation_id"] != conversation_id
        or row["scope_released"]
        or row["state"] not in ("running", "handed_off")
        or not turn
    ):
        raise ConflictError("stale Stop evidence")
    fp = isolation_fingerprint(row)
    runs = related_runs(ledger, row)
    applied = sorted(r["run_id"] for r in runs if _writer(r) and r["applied_state"] == "applied")
    if normal_allow:
        try:
            _workspace_review(ledger, row, runs, fp)
        except (*_ERRORS, KeyError, TypeError):
            pass  # Stop history is still required even if no review can be pinned.
    log = _runtime(ledger, row, "stops")
    with runtime_lock(ledger.db_path.parent, "stops-" + row["dispatch_token"]):
        history = json.loads(log.read_bytes()) if log.exists() else []
        history.append(dict(turn=turn, fp=fp, allow=normal_allow, phase=row["state"], runs=applied))
        write_text_atomic(log, json.dumps(history))


def _normal_stop(
    ledger: Ledger, row: Row, fp: str, baseline: ReviewedBaseline, active_writers: frozenset[str], *,
    after_handoff: bool = False, historical: bool = False,
) -> int | None:
    """Consume only the final Stop in this applied-run epoch, never an earlier matching tree."""
    log = _runtime(ledger, row, "stops")
    if not log.exists():
        return None
    all_entries = json.loads(log.read_bytes())
    expected = baseline.applied_runs & active_writers

    def in_epoch(entry: Row) -> bool:
        return (frozenset(entry.get("runs", ())) & active_writers) == expected

    if historical:
        target = next(
            (i for i in reversed(range(baseline.stop_index, len(all_entries))) if in_epoch(all_entries[i])),
            None,
        )
    else:
        target = len(all_entries) - 1 if len(all_entries) > baseline.stop_index else None
    if (
        target is None
        or all_entries[target]["fp"] != fp
        or not in_epoch(all_entries[target])
        or (after_handoff and all_entries[target]["phase"] != "handed_off")
    ):
        return None
    for i in reversed(range(baseline.stop_index, target + 1)):
        entry = all_entries[i]
        if not in_epoch(entry) or (i < target and entry["fp"] == baseline.fingerprint):
            break
        if entry["allow"] is not True:
            return None
    return target + 1


def _snapshot_run(ledger: Ledger, run: Row) -> tuple[dict[str, str], dict[str, str]]:
    directory = _run_dir(ledger, run)
    snapshot = directory / "baseline_snapshot"
    after = _snapshot_files(Path(run["integration_worktree"]))
    if snapshot.is_dir():
        return _snapshot_files(snapshot), after
    before = after.copy()
    for op in json.loads((directory / "rollback_manifest.json").read_bytes())["ops"]:
        name = op["rel"]
        if after.get(name) != op["new_sha256"]:
            raise ValueError("snapshot receipt mismatch")
        if op["had_orig"]:
            before[name] = op["baseline_sha256"]
        else:
            before.pop(name, None)
    return before, after


def _copy_snapshot(
    target: Path, root: Path, files: dict[str, str], *, after: dict[str, str] | None = None, backup: Path | None = None
) -> None:
    """Copy a verified tree, taking overwritten/deleted preimages from the rollback backup."""
    if is_reparse_or_symlink(root) or (backup and is_reparse_or_symlink(backup)):
        raise ValueError("redirected snapshot source")
    for name, digest in files.items():
        source = backup if backup and after is not None and after.get(name) != digest else root
        dest = _local(target, name)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(_local(source, name), dest)
    if _snapshot_files(target) != files:
        raise ValueError("snapshot copy mismatch")


def _git_strict_ancestor(path: Path, ancestor: str, descendant: str) -> bool:
    return ancestor != descendant and subprocess.run(
        ["git", "merge-base", "--is-ancestor", ancestor, descendant],
        cwd=path, capture_output=True, timeout=60, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    ).returncode == 0


def compute_reviewed_isolation_baseline(
    ledger: Ledger,
    item_id: str,
    *,
    runs: list[Row] | None = None,
    ignore_unapplied: bool = False,
) -> ReviewedBaseline:
    row = _card(ledger, item_id)
    path = Path(row["isolation_path"])
    files = _originals(row) if row["base_fingerprint"].startswith("p4:") else None
    if runs is None:
        runs = related_runs(ledger, row)
    # Prefer a newer matching review, retaining the last verified pin as the
    # starting point for subsequent edits and integration proofs.
    baseline = _workspace_review(ledger, row, runs, isolation_fingerprint(row), allow_previous=True) if runs else None
    if baseline is None:
        baseline = ReviewedBaseline(_digest(files) if files is not None else _initial(row), files=files)
    # A Run can be opened long before it writes, even before its own workspace review.
    writers = [
        r for r in runs
        if r["run_id"] not in baseline.superseded_runs and _writer(r) and r["applied_state"] != "rolled_back"
        and not (ignore_unapplied and r["applied_state"] in ("unapplied", "branch_ready", "patch_exported"))
    ]
    active_writers = baseline.superseded_runs | {r["run_id"] for r in writers}
    writers.sort(key=lambda r: (r.get("applied_seq") or 0, r["updated_at"], r["created_at"]))
    for run in writers:
        if run["applied_state"] != "applied" or normalize_project_root(run["project_root"]) != row["isolation_path"]:
            return replace(baseline, continuous=False)
    pending: list[tuple[str, str, str, Row, Row, dict[str, str] | None, dict[str, str] | None]] = []
    for run in writers:
        proof = _evidence(ledger, run)
        if not _review_approved(proof):
            return replace(baseline, continuous=False)
        if files is None:
            tip = proof["state_id"].removeprefix("git:")
            receipt = _run_dir(ledger, run) / "integration/applied-git.json"
            if receipt.exists() and json.loads(receipt.read_bytes())["applied_commit"] != tip:
                return replace(baseline, continuous=False)
            _git(path, "merge-base", "--is-ancestor", tip, _git_head(path))
            pending.append((_git_tree(path, run["base_commit"]), _git_tree(path, tip), tip, run, proof, None, None))
        else:
            preimage, current = _snapshot_run(ledger, run)
            pending.append((_digest(preimage), _digest(current), "", run, proof, preimage, current))
    while pending:
        # Even an exact tree match must not skip an earlier commit with the same contents.
        eligible = list(range(len(pending)))
        if files is None and len(pending) > 1:
            eligible = [
                i for i, entry in enumerate(pending)
                if not any(
                    j != i and _git_strict_ancestor(path, other[2], entry[2]) for j, other in enumerate(pending)
                )
            ]
        index = next((i for i in eligible if pending[i][0] == baseline.fingerprint), None)
        name, used = baseline.exempt_path, baseline.exempt_lines
        next_stop = baseline.stop_index
        if index is None:
            # Bridge a small edit only at the start of a remaining chain.
            sources = [
                i for i in eligible
                if not any(j != i and other[1] == pending[i][0] for j, other in enumerate(pending))
            ]
            for i in sources or eligible:
                before, _, _, run, _, prior, candidate_files = pending[i]
                stop_after = _normal_stop(ledger, row, before, baseline, active_writers, historical=True)
                if stop_after is None:
                    continue
                directory = _run_dir(ledger, run)
                source = directory / "baseline_snapshot" if prior is not None else path
                if prior is not None and not source.is_dir():
                    try:
                        with TemporaryDirectory() as tmp:
                            _copy_snapshot(
                                Path(tmp), Path(run["integration_worktree"]), prior,
                                after=candidate_files, backup=directory / "rollback_backup",
                            )
                            delta = _small_delta(row, baseline, before, Path(tmp))
                    except (OSError, ValueError):
                        return replace(baseline, continuous=False)
                else:
                    delta = _small_delta(row, baseline, before, source)
                if delta:
                    index = i
                    next_stop = stop_after
                    name, used = delta
                    break
            else:
                return replace(baseline, continuous=False)
        _, after, _, run, proof, _, files = pending.pop(index)
        baseline = ReviewedBaseline(
            after,
            run["run_id"],
            proof["proof_ok"] and not proof.get("verification_deferred"),
            True,
            files,
            name,
            used,
            Path(run["integration_worktree"]) if files is not None else None,
            baseline.superseded_runs,
            applied_runs=baseline.applied_runs | {run["run_id"]},
            stop_index=next_stop,
        )
    return baseline


def _integrated_authors(tasks: list[Row]) -> set[str]:
    return set(collect_target_author_families(
        (task for task in tasks if task["state"] not in {"cancelled", "superseded"}),
        target="integration", include_accepted_unintegrated=False,
    ))


def _after_applied(task: Row, run: Row) -> bool:
    seq = run.get("applied_seq") or 0
    if seq:
        return (task.get("task_seq") or 0) > seq
    # Legacy runs lack an apply sequence. Require a tracked review and independent ordering evidence.
    if not (task.get("task_seq") or 0):
        return False
    writers = [w.get("row_seq") or 0 for w in run["tasks"] if w["integrated"] and _access(w) == "write"]
    return (task["created_at"], task.get("row_seq") or 0) > (run["updated_at"], max(writers, default=0))


def _workspace_review(
    ledger: Ledger, row: Row, runs: list[Row], fp: str, *, allow_previous: bool = False,
) -> ReviewedBaseline | None:
    from oh_bros.contracts import TaskBrief
    from oh_bros.quality.review_orchestrator import review_evidence_trusted

    # Pin the reviewed tree, since committing a previously untracked file changes the Git patch
    # presentation even when its contents are identical. Always revalidate the actual review task.
    root = Path(row["isolation_path"])
    receipt = _runtime(ledger, row, "workspace-review")
    saved = json.loads(receipt.read_bytes()) if receipt.exists() else {}
    snapshot = _runtime(ledger, row, "workspace-review-snapshot") if row["base_fingerprint"].startswith("p4:") else None
    host = {resolve_host_native_family(_paths(ledger))[0]}
    applied_runs = [r for r in runs if _writer(r) and r["applied_state"] == "applied"]
    applied = [r["run_id"] for r in applied_runs]
    applied_set = frozenset(applied)
    pinned = frozenset(saved.get("applied_runs") or ())
    live_excluded, pinned_excluded = host.copy(), host.copy()
    candidates = []
    for run in runs:
        if run["applied_state"] == "applied":
            live_excluded.update(_integrated_authors(run["tasks"]))
        if run["run_id"] in pinned and run["applied_state"] != "rolled_back":
            pinned_excluded.update(_integrated_authors(run["tasks"]))
        for index, task in enumerate(run["tasks"]):
            if (
                task["role"] != "verify_review"
                or _access(task) != "read_only"
                or task["state"] not in {"succeeded", "findings_logged", "accepted"}
                or task["agent_id"].startswith("native:")
                or task.get("executor") == "native"
            ):
                continue
            brief = json.loads(task["brief_json"])
            if brief.get("review_paths") or has_delta_pack(brief.get("upstream_refs") or []):
                continue
            if str(brief.get("review_target") or "").startswith("competing_group:"):
                continue
            obs = _observed(task)
            coverage = obs.get("review_coverage_ok")
            if isinstance(coverage, bool):
                try:
                    review_brief = TaskBrief.model_validate(brief)
                except ValueError:
                    pass  # Preserve the legacy partial-brief coverage rule.
                else:
                    coverage, _ = review_evidence_trusted(
                        brief=review_brief, task_row=task, observed=obs, run_row=run,
                    )
            if (
                obs.get("review_target") != "workspace_diff"
                or obs.get("review_verdict") != "pass"
                or coverage is False
                or not obs.get("diff_sha256")
            ):
                continue
            candidates.append((task, obs, run, index))

    live_diff = None
    # Only the latest eligible review can cover the tree, even on an exact revert.
    for task, obs, run, index in sorted(
        candidates, key=lambda c: (c[0].get("task_seq") or 0, c[0]["created_at"], c[0].get("row_seq") or 0), reverse=True,
    ):
        proof = [task["task_id"], task["attempt"], obs["diff_sha256"], row["base_fingerprint"]]
        saved_review = saved.get("proof") == proof
        excluded = pinned_excluded if saved_review else live_excluded
        if run["applied_state"] not in {"applied", "rolled_back"}:
            excluded = excluded | _integrated_authors(run["tasks"][:index])
        eligibility = evaluate_reviewer_independence(
            task_family=task.get("family"),
            observed_family=(obs["family"] or "") if "family" in obs else None,
            author_families=excluded,
            observed_independence=obs.get("review_independence", "independent"),
            reviewer_families=obs.get("author_families"),
            strict_family_match=False, allow_legacy_alias=False,
        )
        if saved_review:
            if not eligibility.independent or not pinned <= applied_set:
                return None
            exact_current = fp == saved["fp"] and pinned == applied_set
            if not (allow_previous or exact_current):
                return None
            if snapshot is None or (
                snapshot.is_dir()
                and not is_reparse_or_symlink(snapshot)
                and _snapshot_files(snapshot) == saved["files"]
                and _digest(saved["files"]) == saved["fp"]
            ):
                return ReviewedBaseline(
                    saved["fp"], run_id=run["run_id"], files=saved["files"], snapshot=snapshot,
                    superseded_runs=pinned, applied_runs=pinned, stop_index=int(saved.get("stop_index", 0)),
                )
            return None
        if not eligibility.independent:
            continue
        if not all(_after_applied(task, r) for r in applied_runs):
            return None
        if live_diff is None:
            live_diff = compute_live_workspace_diff_sha256(root, ledger=ledger)
        if obs["diff_sha256"] != live_diff:
            return None
        files = _snapshot_files(root) if snapshot else None
        if files is None:
            names = _git(root, "diff", "--name-only", "--no-renames", "-z", row["base_fingerprint"], fp, "--")
            changed = names.decode().split("\0")
        else:
            changed = [c.path for c in _p4_changes(root, row["base_fingerprint"])]
        if any(is_secret_filename(p) for name in changed for p in Path(name).parts):
            continue
        if isolation_fingerprint(row) != fp:
            raise ConflictError("review changed while pinning")
        if snapshot is not None and files is not None:
            if _digest(files) != fp or is_reparse_or_symlink(snapshot):
                raise ConflictError("invalid reviewed snapshot")
            with TemporaryDirectory(dir=receipt.parent) as tmp:
                staged = Path(tmp) / "snapshot"
                staged.mkdir()
                _copy_snapshot(staged, root, files)
                if snapshot.exists():
                    shutil.rmtree(snapshot)
                staged.replace(snapshot)
        stops_log = _runtime(ledger, row, "stops")
        stop_index = len(json.loads(stops_log.read_bytes())) if stops_log.exists() else 0
        write_text_atomic(receipt, json.dumps(dict(
            proof=proof, fp=fp, files=files, applied_runs=applied, stop_index=stop_index,
        )))
        return ReviewedBaseline(fp, run_id=run["run_id"], files=files, snapshot=snapshot,
                                superseded_runs=applied_set, applied_runs=applied_set, stop_index=stop_index)
    return None


def delivery_proofs(ledger: Ledger, row: Row, runs: list[Row], fp: str) -> tuple[bool, bool]:
    if not all(_settled(ledger, row, r) for r in runs):
        raise ConflictError("unsettled Run or unapplied integrated task")
    try:
        base = compute_reviewed_isolation_baseline(ledger, row["item_id"], runs=runs)
    except (*_ERRORS, KeyError, TypeError):
        # An unavailable intermediate proof never waives review, but a complete O -> final review can cover it.
        base = ReviewedBaseline(_initial(row), continuous=False)
    same = base.continuous and bool(base.run_id) and base.fingerprint == fp
    checked = bool(row["last_verified_ok"] and row["last_verified_fp"] == fp) or (same and base.checked)
    if same or _workspace_review(ledger, row, runs, fp):
        # A full workspace review may repair a break in the review chain. In that case a current
        # verification of the final materialized tree still counts, independently of review.
        latest = max(
            (r for r in runs if _writer(r) and r["applied_state"] == "applied"),
            key=lambda r: (r.get("applied_seq") or 0, r["updated_at"]),
            default=None,
        )
        if not checked and latest:
            try:
                evidence = _evidence(ledger, latest)
                if evidence["proof_ok"] and not evidence["active_failures"] and not evidence.get("verification_deferred"):
                    if latest["base_commit"]:
                        tip = evidence["state_id"].removeprefix("git:")
                        checked = _git_tree(Path(row["isolation_path"]), tip) == fp
                    else:
                        checked = _digest(_snapshot_files(Path(latest["integration_worktree"]))) == fp
            except (*_ERRORS, TypeError, KeyError):
                checked = False
        return checked, True
    active_writers = frozenset(r["run_id"] for r in runs if _writer(r) and r["applied_state"] != "rolled_back")
    quick = (
        base.continuous
        and (not runs or row["state"] == "handed_off")
        and _normal_stop(ledger, row, fp, base, active_writers, after_handoff=bool(runs)) is not None
        and _small_delta(row, base, fp, Path(row["isolation_path"])) is not None
    )
    return checked, quick


def handoff_running_item(
    ledger: Ledger,
    item_id: str,
    dispatch_gen: int,
    conversation_id: str,
    *,
    reason: str = "STOP",
    host: Host = ConversationService,
    clock: Clock = _now,
    normal_allow: bool = False,
    turn: str = "first",
    fully_idle: bool = True,
    continuation_active: bool = False,
    decision: str = "allow",
    subagent: bool = False,
) -> Row | None:
    row = _card(ledger, item_id)
    if (
        row["dispatch_gen"] != dispatch_gen
        or row["dispatch_phase"] != "active"
        or row["conversation_id"] != conversation_id
        or row["requeue_requested"]
        or subagent
    ):
        return None
    data = ledger.db_path.parent
    interrupted = reason in {"ERROR", "USER_CANCELED", "NotFound"}
    if not fully_idle or continuation_active or (not interrupted and decision != "allow"):
        # Retain the barrier across watcher takeover until a later root Stop explicitly allows handoff.
        write_text_atomic(_runtime(ledger, row, "continuing"), turn)
        return None
    with runtime_lock(data, "finish-" + row["dispatch_token"]):
        if _card(ledger, item_id) != row:
            return None
        if reason == "idle" and _runtime(ledger, row, "continuing").exists():
            return None
        runs = related_runs(ledger, row)
        if not interrupted:
            try:
                _auto_apply(ledger, row, runs)
            except (*_ERRORS, KeyError, TypeError):
                pass  # Unconfirmed materialization remains unsettled.
            runs = related_runs(ledger, row)
        outcome = "interrupted" if interrupted else "decision"
        measured = None
        try:
            if row["base_fingerprint"].startswith("p4:"):
                validate_snapshot_pin(Path(row["isolation_path"]), row)
            measured = measure_isolation_scopes(row["isolation_path"], row["base_fingerprint"])
            if not interrupted and not measured.empty_diff:
                fp = isolation_fingerprint(row)
                record_stop_evidence(
                    ledger,
                    item_id,
                    dispatch_gen,
                    conversation_id,
                    normal_allow=normal_allow and reason == "STOP",
                    turn=turn,
                )
                if all(delivery_proofs(ledger, row, runs, fp)) and isolation_fingerprint(row) == fp:
                    outcome = "review"
        except (*_ERRORS, KeyError, TypeError, AttributeError):
            pass  # Measurement failure never means empty, evidence failure never means success.
        release = interrupted and (reason == "NotFound" or bool(measured and measured.empty_diff))
        with publication(ledger) as conn:
            if _item(conn, item_id) != row or _runs(conn, row, False) != runs:
                return None
            cur = conn.execute(
                """UPDATE queue_items SET state='handed_off',dispatch_phase='',dispatch_deadline=NULL,
                   outcome=?,scope_released=?,updated_at=?,revision=revision+1 WHERE item_id=? AND dispatch_gen=?
                   AND state='running' AND dispatch_phase='active' AND requeue_requested=0""",
                (outcome, release, _iso(clock()), item_id, dispatch_gen),
            )
            if cur.rowcount != 1:
                return None
            if measured:
                Ledger._replace_queue_item_scopes_in_tx(conn, item_id, measured.scopes)
            _Recheck(conn, row["norm_project_root"], WorkspaceConditions()).candidates()
    _wake(ledger)
    label = {"review": "待审核", "decision": "待决策", "interrupted": "已中断"}[outcome]
    binding = _window(ledger, row)
    diagnostic = {"reason": reason, "outcome": outcome}
    if reason != "NotFound" and binding:
        try:
            host(binding).update(conversation_id, title=_title(row, label), starred=outcome == "decision")
        except (BridgeError, OSError):
            diagnostic["annotation"] = "failed"
    write_text_atomic(_runtime(ledger, row, "handoff"), json.dumps(diagnostic))
    return _card(ledger, item_id)


def _timers(conn: sqlite3.Connection, now: datetime) -> tuple[bool, float | None]:
    stamp = _iso(now)
    deadline = conn.execute(
        """SELECT min(t) FROM (
           SELECT cooldown_until AS t FROM queue_global_config UNION ALL
           SELECT edit_lock_until FROM queue_items WHERE state IN ('queued','deferred') UNION ALL
           SELECT dispatch_deadline FROM queue_items WHERE dispatch_phase='creating') WHERE t>?""",
        (stamp,),
    ).fetchone()[0]
    busy = bool(conn.execute("SELECT 1 FROM queue_items WHERE state='running'").fetchone() or _available(conn, stamp))
    return busy, (datetime.fromisoformat(deadline) - now).total_seconds() if deadline else None


class Watcher:
    def __init__(
        self,
        ledger: Ledger,
        *,
        clock: Clock = _now,
        host: Host = ConversationService,
        sleep: Callable[[float], None] = time.sleep,
        poll: float = 5,
        creation_finished: Callable[[Row], bool] | None = None,
    ):
        self.ledger, self.clock, self.host, self.sleep = ledger, clock, host, sleep
        self.poll, self.creation_finished = poll, creation_finished
        self.expires: str | None = None
        self.idle: set[tuple[str, int, str]] = set()
        self.pid = os.getpid()

    def renew(self) -> bool:
        with self.ledger._tx(immediate=True) as conn:
            current = conn.execute("SELECT watcher_pid,watcher_expires_at FROM queue_global_config").fetchone()
            now = self.clock()
            if self.expires is None:
                if current[0] and (current[1] or "") > _iso(now) and pid_is_alive(current[0]):
                    return False
                self.idle.clear()
            elif tuple(current) != (self.pid, self.expires) or self.expires <= _iso(now):
                return False
            self.expires = _iso(now, 90)
            conn.execute("UPDATE queue_global_config SET watcher_pid=?,watcher_expires_at=?", (self.pid, self.expires))
        return True

    def _release(self, conn: sqlite3.Connection) -> None:
        conn.execute(
            """UPDATE queue_global_config SET watcher_pid=NULL,watcher_expires_at=NULL
                        WHERE watcher_pid=? AND watcher_expires_at=?""",
            (self.pid, self.expires),
        )
        self.expires = None

    def _poll(self, row: Row, idle: set[tuple[str, int, str]]) -> None:
        ledger, key = self.ledger, row["item_id"]
        if row["requeue_requested"]:
            delete_and_requeue_running_item(
                ledger, key, expected_revision=row["revision"], owner="watcher", host=self.host, clock=self.clock
            )
            return
        if row["dispatch_phase"] == "creating":
            if (ledger.get_queue_global_config()["cooldown_until"] or "") <= _iso(self.clock()):
                reconcile_creating(
                    ledger, key, clock=self.clock, host=self.host, creation_finished=self.creation_finished
                )
            return
        binding = _window(ledger, row)
        if not binding:
            return
        identity = (key, row["dispatch_gen"], row["conversation_id"])
        try:
            reply = self.host(binding).get(row["conversation_id"])
        except NotFound:
            reason = "NotFound"
        else:
            state = reply.get("state", {})
            if (
                state.get("runState") != "RUN_STATE_IDLE"
                or state.get("continuationActive")
                or state.get("fullyIdle") is False
                or state.get("decision") in ("continue", "block")
                or _runtime(ledger, row, "continuing").exists()
            ):
                return
            if identity not in self.idle:
                idle.add(identity)
                return
            reason = state.get("terminationReason") or "idle"
        if self.renew():
            handoff_running_item(ledger, *identity, reason=reason, host=self.host, clock=self.clock)

    def cycle(self) -> bool:
        if not self.renew():
            return False
        rebuild_running_flag(self.ledger)
        idle: set[tuple[str, int, str]] = set()
        for row in self.ledger.list_queue_items(state="running"):
            if not self.renew():
                return False
            try:
                self._poll(row, idle)
            except (*_ERRORS, AttributeError):
                continue  # A failed observation breaks the consecutive-idle streak.
        self.idle = idle
        recheck_workspaces(self.ledger, clock=self.clock)
        for _ in range(2):
            if not self.renew():
                return False
            if not dispatch_next(self.ledger, host=self.host, clock=self.clock, lease_valid=self.renew):
                break
        return True

    def run(self) -> None:
        idle_since = None
        marker = self.ledger.db_path.parent / "runtime/queue.wake"
        try:
            while self.cycle():
                now = self.clock()
                with self.ledger._tx(immediate=True) as conn:
                    busy, timer = _timers(conn, now)
                    if busy or timer is not None:
                        idle_since = None
                    else:
                        idle_since = idle_since or now
                        if (now - idle_since).total_seconds() >= 30:
                            self._release(conn)
                            return
                delay = min(self.poll if busy else 30.0, timer if timer is not None else 30.0)
                if idle_since is not None:
                    delay = min(delay, 30 - (now - idle_since).total_seconds())
                if self.sleep is not time.sleep:
                    self.sleep(delay)
                else:
                    stamp = _mtime(marker)
                    end = time.monotonic() + delay
                    while _mtime(marker) == stamp and time.monotonic() < end:
                        time.sleep(max(0, min(0.5, end - time.monotonic())))
        finally:
            if self.expires:
                with self.ledger._tx(immediate=True) as conn:
                    self._release(conn)


def _mtime(path: Path) -> int:
    try:
        return path.stat().st_mtime_ns
    except OSError:
        return 0


_probes: dict[Path, tuple[float, tuple[tuple[Path, int], ...]]] = {}
_probing: set[Path] = set()
_reprobe: set[Path] = set()
_probe_lock = threading.Lock()


def _probe(ledger: Ledger, launch: Callable[[], None]) -> None:
    runtime = ledger.db_path.parent / "runtime"
    marker = runtime / "queue.wake"
    before = _mtime(marker)
    files = [runtime / "ag_bridge.json"]
    with ledger._tx() as conn:
        roots = [r[0] for r in conn.execute(
            """SELECT DISTINCT norm_project_root FROM queue_items WHERE state='deferred'
               AND defer_reason<>'manual_hold' ORDER BY norm_project_root LIMIT 8"""
        )]
    for root in roots:
        git = Path(root) / ".git"
        files.extend((Path(root), git / "HEAD", git / "index", git / "packed-refs"))
        if (git / "HEAD").is_file():
            ref = (git / "HEAD").read_text().strip()
            if ref.startswith("ref: refs/heads/"):
                files.append(_local(git, ref[5:]))
    with ledger._tx() as conn:
        busy, timer = _timers(conn, _now())
    if busy or timer is not None or roots:
        _wake(ledger)
        before = _mtime(marker)
        config = ledger.get_queue_global_config()
        if not ((config["watcher_expires_at"] or "") > _iso(_now()) and pid_is_alive(config["watcher_pid"] or 0)):
            launch()
    _probes[ledger.db_path] = (time.monotonic(), ((marker, before), *((p, _mtime(p)) for p in files)))


def _probe_loop(ledger: Ledger, launch: Callable[[], None]) -> None:
    # Coalesce concurrent requests. A write committed during the probe must get a fresh decision.
    while True:
        try:
            _probe(ledger, launch)
        except _ERRORS:
            _probes.pop(ledger.db_path, None)
        with _probe_lock:
            if ledger.db_path not in _reprobe:
                _probing.discard(ledger.db_path)
                return
            _reprobe.discard(ledger.db_path)


def quick_check_and_wake(ledger: Ledger, *, launch: Callable[[], None] | None = None) -> bool:
    """Entry hot path uses stat only. Expired/uncertain probes are completed off-thread."""
    cache = _probes.get(ledger.db_path)
    if cache and time.monotonic() - cache[0] < 10 and all(_mtime(p) == t for p, t in cache[1]):
        return False

    def start() -> None:
        subprocess.Popen(
            [sys.executable, "-m", "oh_bros.queue.dispatcher", str(ledger.db_path)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            start_new_session=os.name != "nt",
        )

    with _probe_lock:
        if ledger.db_path in _probing:
            _reprobe.add(ledger.db_path)
            return False
        _probing.add(ledger.db_path)
    # A short-lived CLI must finish the launch decision before interpreter shutdown.
    threading.Thread(target=_probe_loop, args=(ledger, launch or start), daemon=False).start()
    return True


if __name__ == "__main__":
    Watcher(Ledger(Path(sys.argv[1]))).run()
