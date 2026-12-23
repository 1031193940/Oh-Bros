"""Window-local ConversationService credentials and crash-conservative queue publication."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import sys
import tempfile
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from oh_bros.storage.artifacts import write_text_atomic

if TYPE_CHECKING:
    from oh_bros.storage.sqlite_ledger import Ledger


class BridgeError(RuntimeError):
    """Public diagnostics must never contain headers, response bodies or transport exceptions."""


class NotFound(BridgeError):
    """Authoritative absence, never connectivity loss."""


@contextmanager
def runtime_lock(data_dir: Path, name: str, timeout: float = 5) -> Iterator[None]:
    """OS locks drop on process death. Never unlink a lock file under a waiter."""
    if not re.fullmatch(r"[\w.-]+", name):
        raise ValueError("invalid queue lock name")
    runtime = data_dir / "runtime"
    runtime.mkdir(mode=0o700, parents=True, exist_ok=True)
    deadline = time.monotonic() + timeout
    with (runtime / f"{name}.lock").open("a+b") as stream:
        stream.seek(0)
        while True:
            try:
                if sys.platform == "win32":
                    import msvcrt

                    msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError("queue lock busy") from None
                time.sleep(0.01)
        yield


def _private_write(path: Path, data: dict[str, Any]) -> None:
    fd, name = tempfile.mkstemp(dir=path.parent, prefix="ag_bridge.json.", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as stream:
            if sys.platform == "win32":
                import ctypes

                # Protected DACL with a single OWNER RIGHTS ACE, installed before writing secrets.
                sd = ctypes.c_void_p()
                adv = ctypes.WinDLL("advapi32", use_last_error=True)
                if not adv.ConvertStringSecurityDescriptorToSecurityDescriptorW(
                    "D:P(A;;FA;;;OW)", 1, ctypes.byref(sd), None
                ):
                    raise BridgeError("private descriptor unavailable")
                try:
                    if not adv.SetFileSecurityW(name, 0x80000004, sd):
                        raise BridgeError("private ACL unavailable")
                finally:
                    ctypes.windll.kernel32.LocalFree(sd)
            else:
                os.fchmod(stream.fileno(), 0o600)
            stream.write(json.dumps(data).encode())
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


@dataclass(frozen=True)
class Binding:
    project_id: str
    ls_address: str
    csrf_token: str = field(repr=False)
    pid: int
    updated_at: str

    def valid(self) -> bool:
        from oh_bros.storage.sqlite_ledger import pid_is_alive

        try:
            match = re.fullmatch(r"(?:127\.0\.0\.1|localhost|\[::1\]):([0-9]{1,5})", self.ls_address)
            age = datetime.now(UTC) - datetime.fromisoformat(self.updated_at)
            return bool(
                match
                and 0 < int(match[1]) < 65536
                and self.project_id.strip()
                and re.fullmatch(r"[!-~]+", self.csrf_token)
                and pid_is_alive(self.pid)
                and timedelta(seconds=-5) <= age < timedelta(hours=24)
            )
        except (TypeError, ValueError, AttributeError, OverflowError):
            return False


def _bindings(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_bytes())
        if isinstance(value, dict):
            return value
    except FileNotFoundError:
        return {}
    except (ValueError, OSError):
        pass
    raise BridgeError("cannot read window bindings")


def get_binding(data_dir: Path, norm_project_root: str) -> Binding | None:
    try:
        record = _bindings(data_dir / "runtime/ag_bridge.json").get(norm_project_root)
        if not isinstance(record, dict):
            return None
        binding = Binding(**record)
        return binding if binding.valid() else None
    except (BridgeError, TypeError):
        return None


def refresh_bridge(
    ledger: Ledger,
    project_root: str | Path,
    *,
    source: str = "hook",
    env: Mapping[str, str] | None = None,
    window_pid: int | None = None,
) -> bool:
    """Only window hooks may establish or switch ownership. Shared stdio can refresh its own window."""
    from oh_bros.workspace.project_root import resolve_logical_workspace_root

    env = os.environ if env is None else env
    try:
        pid = window_pid or int(
            env.get("ANTIGRAVITY_WINDOW_PID") or env.get("ANTIGRAVITY_PID") or (os.getppid() if source == "hook" else 0)
        )
        binding = Binding(
            env["ANTIGRAVITY_PROJECT_ID"],
            env["ANTIGRAVITY_LS_ADDRESS"],
            env["ANTIGRAVITY_CSRF_TOKEN"],
            pid,
            datetime.now(UTC).isoformat(),
        )
    except (KeyError, ValueError):
        return False
    if source not in {"hook", "stdio", "mcp"} or not binding.valid():
        return False
    norm = resolve_logical_workspace_root(project_root, ledger)
    claimed = env.get("ANTIGRAVITY_PROJECT_ROOT")
    if claimed and resolve_logical_workspace_root(claimed, ledger) != norm:
        return False
    data = ledger.db_path.parent
    path = data / "runtime/ag_bridge.json"
    with runtime_lock(data, "ag_bridge"):
        records = _bindings(path)
        old = records.get(norm, {})
        if source != "hook" and (
            not isinstance(old, dict) or any(old.get(k) != v for k, v in asdict(binding).items() if k != "updated_at")
        ):
            return False
        if any(
            k != norm and isinstance(v, dict) and v.get("project_id") == binding.project_id for k, v in records.items()
        ):
            return False
        records[norm] = asdict(binding)
        _private_write(path, records)
    if not isinstance(old, dict) or any(old.get(k) != v for k, v in asdict(binding).items() if k != "updated_at"):
        (data / "runtime/queue.wake").touch()
    return True


def remove_binding(data_dir: Path, norm_project_root: str, expected: Binding) -> bool:
    with runtime_lock(data_dir, "ag_bridge"):
        path = data_dir / "runtime/ag_bridge.json"
        records = _bindings(path)
        if records.get(norm_project_root) != asdict(expected):
            return False
        del records[norm_project_root]
        _private_write(path, records)
        return True


Transport = Callable[[str, dict[str, str], dict[str, Any]], tuple[int, dict[str, Any]]]


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


def _post(url: str, headers: dict[str, str], body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    request = urllib.request.Request(url, json.dumps(body).encode(), headers, method="POST")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
    try:
        response = opener.open(request, timeout=10)
    except urllib.error.HTTPError as exc:
        response = exc
    with response:
        if response.status == 404:
            return 404, {}
        return response.status, json.loads(response.read() or b"{}")


class ConversationService:
    def __init__(self, binding: Binding, transport: Transport = _post):
        self.binding = binding
        self.transport = transport

    def _call(self, method: str, **payload: Any) -> dict[str, Any]:
        b = self.binding
        if not b.valid():
            raise BridgeError("window unavailable")
        headers = {
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
            "x-antigravity-csrf-token": b.csrf_token,
        }
        try:
            status, body = self.transport(
                f"http://{b.ls_address}/product.v1.ConversationService/{method}", headers, payload
            )
        except Exception:
            raise BridgeError("host request failed") from None
        if status == 404 or (isinstance(body, dict) and body.get("code") == "not_found" and status not in (401, 403)):
            raise NotFound("conversation absent")
        if not isinstance(body, dict) or not 200 <= status < 300 or body.get("code"):
            raise BridgeError("host rejected request")
        return body

    def create(self, title: str, tags: list[str], prompt: str) -> str:
        reply = self._call(
            "CreateConversation", projectId=self.binding.project_id, title=title, tags=tags, prompt=[{"text": prompt}]
        )
        row = reply.get("conversation")
        if (
            not isinstance(row, dict)
            or not isinstance(row.get("id"), str)
            or not row["id"]
            or row.get("projectId", self.binding.project_id) != self.binding.project_id
        ):
            raise BridgeError("missing conversation identity")
        return row["id"]

    def list_conversations(self, tags: list[str]) -> Iterator[dict[str, Any]]:
        page = ""
        seen: set[str] = set()
        while page not in seen:
            seen.add(page)
            body = self._call(
                "ListConversations",
                projectId=self.binding.project_id,
                tags=tags,
                pageSize=100,
                pageToken=page,
                includeArchived=True,
            )
            rows = body.get("conversations")
            page = body.get("nextPageToken", "")
            if not isinstance(rows, list) or not isinstance(page, str) or not all(isinstance(r, dict) for r in rows):
                raise BridgeError("incomplete conversation page")
            yield from rows
            if not page:
                return
        raise BridgeError("pagination loop")

    def get(self, conversation_id: str) -> dict[str, Any]:
        reply = self._call("GetConversation", conversationId=conversation_id)
        row = reply.get("conversation", reply)
        if (
            not isinstance(row, dict)
            or row.get("id", conversation_id) != conversation_id
            or row.get("projectId", self.binding.project_id) != self.binding.project_id
        ):
            raise BridgeError("invalid conversation")
        return row

    def update(self, conversation_id: str, **annotations: Any) -> None:
        self._call("UpdateConversation", conversationId=conversation_id, annotations=annotations)

    def delete(self, conversation_id: str) -> None:
        self._call("DeleteConversation", conversationId=conversation_id)


def _flag(ledger: Ledger) -> Path:
    return ledger.db_path.parent / "runtime/queue_running.flag"


def validate_snapshot_pin(root: Path, item: Mapping[str, Any]) -> None:
    """The #have fingerprint alone cannot detect a rewritten manifest plus matching copies."""
    if root.parent.name != "queue_snapshots" or root.name != item["item_id"]:
        return
    stamp = root.parent.parent / "runtime" / f"{root.name}.{item['dispatch_gen']}.allocated"
    if stamp.is_file():
        digest = hashlib.sha256((root / "base_manifest.json").read_bytes()).hexdigest()
        if stamp.read_text("utf-8") != digest:
            raise ValueError("P4 baseline manifest changed")


def read_running_flag(data_dir: Path) -> list[dict[str, Any]]:
    try:
        rows = json.loads((data_dir / "runtime/queue_running.flag").read_bytes())
    except FileNotFoundError:
        return []
    except ValueError:
        raise BridgeError("incomplete running index") from None
    keys = {
        "item_id",
        "norm_project_root",
        "dispatch_token",
        "dispatch_gen",
        "conversation_id",
        "isolation_path",
        "real_root",
    }
    if (
        not isinstance(rows, list)
        or not 1 <= len(rows) <= 2
        or not all(
            isinstance(r, dict) and keys <= r.keys()
            and all(isinstance(r[k], str) and r[k].strip() for k in keys - {"conversation_id", "dispatch_gen"})
            and type(r["dispatch_gen"]) is int and r["dispatch_gen"] > 0
            and (r["conversation_id"] is None or (isinstance(r["conversation_id"], str) and r["conversation_id"].strip()))
            for r in rows
        )
    ):
        raise BridgeError("incomplete running index")
    return rows


def _publish(ledger: Ledger, conn: sqlite3.Connection) -> None:
    rows = [
        dict(r)
        for r in conn.execute(
            """SELECT item_id,norm_project_root,dispatch_token,dispatch_gen,conversation_id,isolation_path,
                  project_root AS real_root FROM queue_items JOIN queue_workspace_policies USING(norm_project_root)
           WHERE state='running' ORDER BY item_id"""
        )
    ]
    if rows:
        write_text_atomic(_flag(ledger), json.dumps(rows, separators=(",", ":")))
    else:
        _flag(ledger).unlink(missing_ok=True)


def _repair(ledger: Ledger) -> None:
    with ledger._tx() as conn:
        _publish(ledger, conn)


def rebuild_running_flag(ledger: Ledger) -> None:
    with runtime_lock(ledger.db_path.parent, "queue_publish"):
        _repair(ledger)


@contextmanager
def publication(ledger: Ledger, *, acquiring: bool = False) -> Iterator[sqlite3.Connection]:
    """Publish additions before commit. Remove protection only after commit."""
    with runtime_lock(ledger.db_path.parent, "queue_publish"):
        try:
            with ledger._tx(immediate=True) as conn:
                yield conn
                if acquiring:
                    _publish(ledger, conn)
        except BaseException:
            _repair(ledger)
            raise
        if not acquiring:
            _repair(ledger)
