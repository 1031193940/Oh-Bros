"""Zero-Daemon SQLite WAL incremental code index, sealed immutable snapshots,
host HMAC-signed keyset cursors, and cross-process query authorization (S-layer).

Layer invariant: depends ONLY on stdlib and C-layer (`oh_bros.paths`). Never imports
W, Q, X, or E modules (zero `SW`/`SQ` forbidden edges).
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import shutil
import sqlite3
import stat
import sys
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from oh_bros.paths import OhBrosPaths, ensure_cache_dir, ensure_state_dirs

INDEX_SCHEMA_VERSION = 1
PARSER_VERSION = "v1"
RESOLVER_VERSION = "v1"
DEFAULT_CURSOR_TTL_S = 1800
DEFAULT_QUERY_AUTH_TTL_S = 3600
MAX_QUERY_LIMIT = 200
MAX_SEALED_SNAPSHOTS = 2
_HOST_QUERY_SECRET_FILENAME = "host_query_secret.key"
_QUERY_AUTH_FILENAME = "query_auth.json"
_BASE64URL_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_VALID_QUERY_OPS = frozenset({"find_symbol", "find_references", "file_outline", "search_files", "index_stats"})


def _utc_now_ts() -> float:
    return time.time()


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _is_link(path: Path) -> bool:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        return True
    return stat.S_ISLNK(info.st_mode) or bool(
        getattr(info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    )


def repo_index_key(project_root: Path) -> str:
    """Stable short hash key for a project root's code index directory."""
    try:
        canonical = str(Path(project_root).resolve())
    except OSError:
        canonical = os.path.abspath(str(project_root))
    if sys.platform == "win32":
        canonical = canonical.casefold()
    return hashlib.sha256(canonical.encode("utf-8", errors="surrogatepass")).hexdigest()[:24]


def repo_index_dir(paths: OhBrosPaths, project_root: Path, *, create: bool = False) -> Path:
    """Return `<cache_dir>/code_index/<repo_key>` (validating lexical cache dir when creating)."""
    key = repo_index_key(project_root)
    if create:
        root = ensure_cache_dir(paths, subdir="code_index", strict_lexical=True)
        target = root / key
        if _is_link(target):
            raise ValueError(f"unsafe_code_index_dir_link: {target}")
        target.mkdir(parents=True, exist_ok=True)
        return target
    return paths.cache_dir / "code_index" / key


def repo_index_db_path(paths: OhBrosPaths, project_root: Path, *, create: bool = False) -> Path:
    return repo_index_dir(paths, project_root, create=create) / "index.sqlite"


def repo_snapshots_dir(paths: OhBrosPaths, project_root: Path, *, create: bool = False) -> Path:
    snap_dir = repo_index_dir(paths, project_root, create=create) / "snapshots"
    if create:
        if _is_link(snap_dir):
            raise ValueError(f"unsafe_code_index_snapshots_link: {snap_dir}")
        snap_dir.mkdir(parents=True, exist_ok=True)
    return snap_dir


# ── Host-private HMAC key, signed keyset cursors & `q1.<Base64URL>` tokens ──


def _b64u_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _b64u_decode(token: str) -> bytes:
    if not token or not _BASE64URL_RE.fullmatch(token):
        raise ValueError("invalid_base64url_token")
    pad = "=" * ((4 - len(token) % 4) % 4)
    return base64.urlsafe_b64decode(token + pad)


def encode_code_query_token(query: Mapping[str, Any]) -> str:
    """Encode a structured host query into canonical `q1.<unpadded-Base64URL>` (zero `=`/`@`/metachars)."""
    canonical = json.dumps(dict(query), ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return "q1." + _b64u_encode(canonical)


def decode_code_query_token(raw: str) -> dict[str, Any]:
    """Decode either `q1.<unpadded-Base64URL>` or a direct JSON object string (argv invocation)."""
    text = str(raw or "").strip()
    if not text:
        raise ValueError("empty_code_query")
    if text.startswith("q1."):
        body = text[3:]
        decoded = _b64u_decode(body)
        parsed = json.loads(decoded.decode("utf-8"))
    elif text.startswith("{"):
        parsed = json.loads(text)
    else:
        raise ValueError("invalid_code_query_format")
    if not isinstance(parsed, dict):
        raise ValueError("code_query_must_be_object")
    op = str(parsed.get("op") or "").strip()
    if op not in _VALID_QUERY_OPS:
        raise ValueError(f"unsupported_code_query_op:{op}")
    return parsed


def _host_query_secret_path(paths: OhBrosPaths) -> Path:
    return paths.data_dir / _HOST_QUERY_SECRET_FILENAME


def _load_or_create_host_query_secret(paths: OhBrosPaths, *, create: bool = True) -> bytes:
    """Load (or atomically create) the host-private 32-byte HMAC secret (never exposed to workers)."""
    secret_path = _host_query_secret_path(paths)
    if _is_link(paths.data_dir) or _is_link(secret_path):
        raise PermissionError("unsafe_host_query_secret_path")
    if secret_path.is_file():
        data = secret_path.read_bytes().strip()
        if len(data) < 32:
            raise ValueError("corrupt_host_query_secret")
        return data
    if not create:
        raise FileNotFoundError("host_query_secret_missing")
    ensure_state_dirs(paths)
    key = secrets.token_bytes(32)
    tmp = secret_path.with_name(f".{_HOST_QUERY_SECRET_FILENAME}.{os.getpid()}.{secrets.token_hex(4)}.tmp")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    fd = os.open(tmp, flags, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            fd = -1
            stream.write(key)
            stream.flush()
            try:
                os.fsync(stream.fileno())
            except OSError:
                pass
        try:
            os.replace(tmp, secret_path)
        except OSError:
            pass
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
        tmp.unlink(missing_ok=True)
    return secret_path.read_bytes().strip()


def _query_digest(query: Mapping[str, Any]) -> str:
    canonical = {k: v for k, v in query.items() if k not in ("cursor", "limit")}
    raw = json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:32]


def encode_signed_cursor(
    paths: OhBrosPaths,
    *,
    generation: int,
    tree_key: str,
    query_digest: str,
    policy_digest: str,
    last_key: list[Any],
    ttl_s: int = DEFAULT_CURSOR_TTL_S,
) -> str:
    """Create a host HMAC-SHA256 signed unpadded Base64URL keyset pagination cursor."""
    secret = _load_or_create_host_query_secret(paths, create=True)
    body = {
        "v": 1,
        "generation": int(generation),
        "tree_key": str(tree_key),
        "query_digest": str(query_digest),
        "policy_digest": str(policy_digest),
        "last_key": list(last_key),
        "expires_at": int(_utc_now_ts()) + max(10, int(ttl_s)),
    }
    body_bytes = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    mac = hmac.new(secret, body_bytes, hashlib.sha256).hexdigest()
    envelope = json.dumps({**body, "mac": mac}, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return _b64u_encode(envelope)


def verify_signed_cursor(
    paths: OhBrosPaths,
    cursor_token: str,
    *,
    expected_generation: int,
    expected_tree_key: str,
    expected_query_digest: str,
    expected_policy_digest: str,
) -> list[Any]:
    """Verify HMAC signature, expiry, generation, tree_key, query_digest, and policy_digest."""
    try:
        secret = _load_or_create_host_query_secret(paths, create=False)
    except (FileNotFoundError, PermissionError, ValueError) as exc:
        raise ValueError(f"cursor_invalid: {exc}") from exc
    try:
        raw = _b64u_decode(cursor_token.strip())
        parsed = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise ValueError("cursor_invalid") from exc
    if not isinstance(parsed, dict) or parsed.get("v") != 1:
        raise ValueError("cursor_invalid")
    mac = parsed.get("mac")
    if not isinstance(mac, str) or not re.fullmatch(r"[0-9a-f]{64}", mac):
        raise ValueError("cursor_invalid")
    body = {k: v for k, v in parsed.items() if k != "mac"}
    body_bytes = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    expected_mac = hmac.new(secret, body_bytes, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(mac, expected_mac):
        raise ValueError("cursor_invalid")
    expires_at = parsed.get("expires_at")
    if type(expires_at) is not int or int(_utc_now_ts()) > expires_at:
        raise ValueError("stale_cursor: expired")
    if (
        parsed.get("generation") != expected_generation
        or parsed.get("tree_key") != expected_tree_key
        or parsed.get("query_digest") != expected_query_digest
        or parsed.get("policy_digest") != expected_policy_digest
    ):
        raise ValueError("stale_cursor: index_or_policy_changed")
    last_key = parsed.get("last_key")
    if not isinstance(last_key, list) or not last_key:
        raise ValueError("cursor_invalid")
    return last_key


# ── Cross-process query authorization record (`<run_dir>/query_auth.json`) ──


def query_auth_path(run_dir: Path) -> Path:
    return Path(run_dir) / _QUERY_AUTH_FILENAME


def publish_query_auth(
    paths: OhBrosPaths,
    run_dir: Path,
    *,
    run_id: str,
    project_root: Path,
    tree_key: str,
    policy_digest: str = "",
    owner: str = "",
    ttl_s: int = DEFAULT_QUERY_AUTH_TTL_S,
    queue_item_id: str = "",
    dispatch_gen: int = 0,
    isolation_path: str = "",
) -> dict[str, Any]:
    """Publish a host HMAC-authenticated cross-process query authorization record for `run_id`."""
    secret = _load_or_create_host_query_secret(paths, create=True)
    run_path = Path(run_dir)
    if _is_link(run_path):
        raise PermissionError("unsafe_run_dir_link")
    run_path.mkdir(parents=True, exist_ok=True)
    auth_file = query_auth_path(run_path)
    if _is_link(auth_file):
        raise PermissionError("unsafe_query_auth_link")
    canonical_root = str(Path(project_root).resolve())
    body = {
        "v": 1,
        "run_id": str(run_id),
        "owner": str(owner),
        "project_root": canonical_root,
        "tree_key": str(tree_key),
        "policy_digest": str(policy_digest),
        "queue_item_id": str(queue_item_id),
        "dispatch_gen": int(dispatch_gen),
        "isolation_path": str(isolation_path),
        "issued_at": _utc_now_iso(),
        "expires_at": int(_utc_now_ts()) + max(30, int(ttl_s)),
    }
    body_bytes = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    mac = hmac.new(secret, body_bytes, hashlib.sha256).hexdigest()
    record = {**body, "mac": mac}
    tmp = auth_file.with_name(f".{_QUERY_AUTH_FILENAME}.{os.getpid()}.{secrets.token_hex(4)}.tmp")
    tmp.write_text(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, auth_file)
    return record


def verify_query_auth(
    paths: OhBrosPaths,
    run_dir: Path,
    *,
    run_id: str,
    expected_root: Path | None = None,
    expected_tree_key: str | None = None,
    expected_policy_digest: str | None = None,
    expected_queue_item_id: str | None = None,
    expected_dispatch_gen: int | None = None,
) -> dict[str, Any]:
    """Independently verify `<run_dir>/query_auth.json` across CLI processes (fail-closed)."""
    secret = _load_or_create_host_query_secret(paths, create=False)
    auth_file = query_auth_path(run_dir)
    if _is_link(Path(run_dir)) or _is_link(auth_file) or not auth_file.is_file():
        raise PermissionError("query_auth_missing_or_unsafe")
    try:
        record = json.loads(auth_file.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise PermissionError(f"query_auth_corrupt: {exc}") from exc
    if not isinstance(record, dict) or record.get("v") != 1:
        raise PermissionError("query_auth_invalid")
    mac = record.get("mac")
    if not isinstance(mac, str) or not re.fullmatch(r"[0-9a-f]{64}", mac):
        raise PermissionError("query_auth_invalid_mac")
    body = {k: v for k, v in record.items() if k != "mac"}
    body_bytes = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    expected_mac = hmac.new(secret, body_bytes, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(mac, expected_mac):
        raise PermissionError("query_auth_mac_mismatch")
    if record.get("run_id") != run_id:
        raise PermissionError("query_auth_run_mismatch")
    expires_at = record.get("expires_at")
    if type(expires_at) is not int or int(_utc_now_ts()) > expires_at:
        raise PermissionError("query_auth_expired")
    if expected_root is not None:
        exp_norm = os.path.normcase(str(Path(expected_root).resolve()))
        rec_norm = os.path.normcase(str(Path(record["project_root"]).resolve()))
        if exp_norm != rec_norm:
            raise PermissionError("query_auth_root_mismatch")
    if expected_tree_key is not None and record.get("tree_key") != expected_tree_key:
        raise PermissionError("query_auth_tree_mismatch")
    if expected_policy_digest is not None and record.get("policy_digest") != expected_policy_digest:
        raise PermissionError("query_auth_policy_mismatch")
    if expected_queue_item_id is not None and record.get("queue_item_id") != expected_queue_item_id:
        raise PermissionError("query_auth_queue_item_mismatch")
    if expected_dispatch_gen is not None and record.get("dispatch_gen") != expected_dispatch_gen:
        raise PermissionError("query_auth_dispatch_gen_mismatch")
    return record


# ── Index data models (pure S-layer records) ──


@dataclass(frozen=True)
class ExtractedSymbol:
    symbol_id: str
    name: str
    qualified_name: str
    kind: str  # class | function | method | async_function | interface | struct | trait | type | const | heading
    signature: str
    start_line: int
    end_line: int
    start_byte: int
    end_byte: int


@dataclass(frozen=True)
class ExtractedRef:
    target_name: str
    line: int
    ref_kind: str  # call | import | type | attr


@dataclass(frozen=True)
class L1BlobRecord:
    l1_key: str
    raw_sha256: str
    language: str
    parser_version: str
    decoding_policy: str
    rendered_sha256: str
    line_count: int
    byte_size: int
    skeleton_text: str
    symbols: tuple[ExtractedSymbol, ...] = ()
    raw_imports: tuple[str, ...] = ()
    refs: tuple[ExtractedRef, ...] = ()


@dataclass(frozen=True)
class L2FileUpsert:
    rel_path: str
    l1: L1BlobRecord
    module_name: str
    package_root: str
    mtime_ns: int
    file_size: int
    coverage: str = "complete"


@dataclass
class IndexGenerationMeta:
    generation: int = 0
    tree_key: str = ""
    head_commit: str = ""
    source_kind: str = "local"
    coverage: str = "partial"
    negative_result_authoritative: bool = False
    prev_dirty_paths: list[str] = field(default_factory=list)
    prev_overlay_paths: list[str] = field(default_factory=list)
    latest_snapshot_path: str = ""
    updated_at: str = ""


# ── Non-blocking single-writer lock & SQLite WAL + sealed immutable snapshot store ──


@contextmanager
def _try_writer_lock(index_dir: Path) -> Iterator[bool]:
    """Non-blocking single-writer mutex (`try_lock`). Yields False immediately if contended."""
    lock_path = index_dir / "index.writer.lock"
    if _is_link(index_dir) or _is_link(lock_path):
        yield False
        return
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    try:
        fd = os.open(lock_path, flags, 0o600)
    except OSError:
        yield False
        return
    acquired = False
    try:
        with os.fdopen(fd, "r+b") as lock_file:
            fd = -1
            if sys.platform == "win32":
                import msvcrt

                lock_file.seek(0)
                if lock_file.read(1) == b"":
                    lock_file.write(b"\x00")
                    lock_file.flush()
                try:
                    lock_file.seek(0)
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
                    acquired = True
                except OSError:
                    acquired = False
            else:
                import fcntl

                try:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    acquired = True
                except OSError:
                    acquired = False
            try:
                yield acquired
            finally:
                if acquired:
                    try:
                        if sys.platform == "win32":
                            import msvcrt

                            lock_file.seek(0)
                            msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
                        else:
                            import fcntl

                            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
                    except OSError:
                        pass
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass


_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS l1_blobs (
    l1_key TEXT PRIMARY KEY,
    raw_sha256 TEXT NOT NULL,
    language TEXT NOT NULL,
    parser_version TEXT NOT NULL,
    decoding_policy TEXT NOT NULL,
    rendered_sha256 TEXT NOT NULL,
    line_count INTEGER NOT NULL,
    byte_size INTEGER NOT NULL,
    skeleton_text TEXT NOT NULL,
    symbols_json TEXT NOT NULL,
    raw_imports_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS l2_files (
    tree_key TEXT NOT NULL,
    rel_path TEXT NOT NULL,
    generation INTEGER NOT NULL,
    l1_key TEXT NOT NULL,
    raw_sha256 TEXT NOT NULL,
    rendered_sha256 TEXT NOT NULL,
    module_name TEXT NOT NULL,
    package_root TEXT NOT NULL,
    resolver_version TEXT NOT NULL,
    mtime_ns INTEGER NOT NULL,
    file_size INTEGER NOT NULL,
    coverage TEXT NOT NULL,
    PRIMARY KEY (tree_key, rel_path)
);
CREATE TABLE IF NOT EXISTS l2_symbols (
    tree_key TEXT NOT NULL,
    rel_path TEXT NOT NULL,
    symbol_id TEXT NOT NULL,
    name TEXT NOT NULL,
    qualified_name TEXT NOT NULL,
    kind TEXT NOT NULL,
    signature TEXT NOT NULL,
    start_line INTEGER NOT NULL,
    end_line INTEGER NOT NULL,
    start_byte INTEGER NOT NULL,
    end_byte INTEGER NOT NULL,
    l1_key TEXT NOT NULL,
    PRIMARY KEY (tree_key, rel_path, symbol_id)
);
CREATE INDEX IF NOT EXISTS idx_l2_symbols_name ON l2_symbols (tree_key, name, rel_path, start_line);
CREATE INDEX IF NOT EXISTS idx_l2_symbols_qname ON l2_symbols (tree_key, qualified_name, rel_path, start_line);
CREATE TABLE IF NOT EXISTS l2_refs (
    tree_key TEXT NOT NULL,
    target_name TEXT NOT NULL,
    rel_path TEXT NOT NULL,
    line INTEGER NOT NULL,
    ref_kind TEXT NOT NULL,
    PRIMARY KEY (tree_key, target_name, rel_path, line, ref_kind)
);
CREATE INDEX IF NOT EXISTS idx_l2_refs_target ON l2_refs (tree_key, target_name, rel_path, line);
CREATE INDEX IF NOT EXISTS idx_l2_refs_path ON l2_refs (tree_key, rel_path);
"""


def make_l1_key(
    raw_sha256: str,
    language: str,
    *,
    parser_version: str = PARSER_VERSION,
    decoding_policy: str = "utf-8-replace-lf",
) -> str:
    """Path-independent content key for L1 blobs (reusable across branches, worktrees, and renames)."""
    return hashlib.sha256(
        f"{raw_sha256}|{language}|{parser_version}|{decoding_policy}".encode("utf-8")
    ).hexdigest()[:32]


class CodeIndexStore:
    """Host-owned independent SQLite WAL store + sealed immutable snapshot publisher."""

    def __init__(self, paths: OhBrosPaths, project_root: Path) -> None:
        self.paths = paths
        self.project_root = Path(project_root)
        self.index_dir = repo_index_dir(paths, self.project_root, create=True)
        self.db_path = self.index_dir / "index.sqlite"
        self.snapshots_dir = repo_snapshots_dir(paths, self.project_root, create=True)

    def _connect_rw(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=2.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.executescript(_SCHEMA_SQL)
        return conn

    def read_meta(self) -> IndexGenerationMeta:
        if not self.db_path.is_file() or _is_link(self.db_path):
            return IndexGenerationMeta()
        try:
            with closing(sqlite3.connect(f"{self.db_path.resolve().as_uri()}?mode=ro", uri=True, timeout=0.5)) as conn:
                rows = dict(conn.execute("SELECT key, value FROM meta").fetchall())
        except sqlite3.Error:
            return IndexGenerationMeta()
        return _meta_from_kv(rows)

    def existing_file_stamps(self, tree_key: str) -> dict[str, tuple[int, int, str, str]]:
        """Return `{rel_path: (mtime_ns, file_size, raw_sha256, l1_key)}` for fast incremental diffing."""
        if not self.db_path.is_file() or _is_link(self.db_path):
            return {}
        try:
            with closing(sqlite3.connect(f"{self.db_path.resolve().as_uri()}?mode=ro", uri=True, timeout=0.5)) as conn:
                rows = conn.execute(
                    "SELECT rel_path, mtime_ns, file_size, raw_sha256, l1_key FROM l2_files WHERE tree_key = ?",
                    (tree_key,),
                ).fetchall()
                return {str(r[0]): (int(r[1]), int(r[2]), str(r[3]), str(r[4])) for r in rows}
        except sqlite3.Error:
            return {}

    def has_l1_blob(self, l1_key: str) -> bool:
        if not self.db_path.is_file() or _is_link(self.db_path):
            return False
        try:
            with closing(sqlite3.connect(f"{self.db_path.resolve().as_uri()}?mode=ro", uri=True, timeout=0.5)) as conn:
                return conn.execute("SELECT 1 FROM l1_blobs WHERE l1_key = ?", (l1_key,)).fetchone() is not None
        except sqlite3.Error:
            return False

    def commit_generation(
        self,
        *,
        tree_key: str,
        head_commit: str,
        source_kind: str,
        upserts: Sequence[L2FileUpsert],
        tombstones: Sequence[str],
        prev_dirty_paths: Sequence[str],
        prev_overlay_paths: Sequence[str],
        coverage: str = "complete",
        negative_result_authoritative: bool = True,
        reset_tree: bool = False,
    ) -> tuple[bool, IndexGenerationMeta]:
        """Commit one incremental generation under non-blocking writer mutex and publish a sealed snapshot.

        Returns `(committed, meta)`. On lock contention or DB corruption, returns `(False, fallback_meta)`
        with `coverage="partial", negative_result_authoritative=False`.
        """
        with _try_writer_lock(self.index_dir) as acquired:
            if not acquired:
                fallback = self.read_meta()
                fallback.coverage = "partial"
                fallback.negative_result_authoritative = False
                return False, fallback
            try:
                with closing(self._connect_rw()) as conn:
                    conn.execute("BEGIN IMMEDIATE")
                    kv = dict(conn.execute("SELECT key, value FROM meta").fetchall())
                    cur_meta = _meta_from_kv(kv)
                    next_gen = cur_meta.generation + 1

                    if reset_tree:
                        conn.execute("DELETE FROM l2_files WHERE tree_key = ?", (tree_key,))
                        conn.execute("DELETE FROM l2_symbols WHERE tree_key = ?", (tree_key,))
                        conn.execute("DELETE FROM l2_refs WHERE tree_key = ?", (tree_key,))

                    # 1. Apply Tombstones (deleted, type-changed, parse-failed, dirty-to-clean removed).
                    for rel in dict.fromkeys(tombstones):
                        conn.execute("DELETE FROM l2_files WHERE tree_key = ? AND rel_path = ?", (tree_key, rel))
                        conn.execute("DELETE FROM l2_symbols WHERE tree_key = ? AND rel_path = ?", (tree_key, rel))
                        conn.execute("DELETE FROM l2_refs WHERE tree_key = ? AND rel_path = ?", (tree_key, rel))

                    # 2. Apply L1 (path-independent) and L2 (path-bound) upserts.
                    for item in upserts:
                        blob = item.l1
                        conn.execute(
                            """INSERT OR REPLACE INTO l1_blobs
                               (l1_key, raw_sha256, language, parser_version, decoding_policy, rendered_sha256,
                                line_count, byte_size, skeleton_text, symbols_json, raw_imports_json)
                               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                            (
                                blob.l1_key,
                                blob.raw_sha256,
                                blob.language,
                                blob.parser_version,
                                blob.decoding_policy,
                                blob.rendered_sha256,
                                blob.line_count,
                                blob.byte_size,
                                blob.skeleton_text,
                                json.dumps(
                                    [
                                        {
                                            "symbol_id": s.symbol_id,
                                            "name": s.name,
                                            "qualified_name": s.qualified_name,
                                            "kind": s.kind,
                                            "signature": s.signature,
                                            "start_line": s.start_line,
                                            "end_line": s.end_line,
                                            "start_byte": s.start_byte,
                                            "end_byte": s.end_byte,
                                        }
                                        for s in blob.symbols
                                    ],
                                    ensure_ascii=False,
                                    separators=(",", ":"),
                                ),
                                json.dumps(list(blob.raw_imports), ensure_ascii=False, separators=(",", ":")),
                            ),
                        )
                        conn.execute(
                            """INSERT OR REPLACE INTO l2_files
                               (tree_key, rel_path, generation, l1_key, raw_sha256, rendered_sha256,
                                module_name, package_root, resolver_version, mtime_ns, file_size, coverage)
                               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                            (
                                tree_key,
                                item.rel_path,
                                next_gen,
                                blob.l1_key,
                                blob.raw_sha256,
                                blob.rendered_sha256,
                                item.module_name,
                                item.package_root,
                                RESOLVER_VERSION,
                                item.mtime_ns,
                                item.file_size,
                                item.coverage,
                            ),
                        )
                        conn.execute(
                            "DELETE FROM l2_symbols WHERE tree_key = ? AND rel_path = ?",
                            (tree_key, item.rel_path),
                        )
                        conn.execute(
                            "DELETE FROM l2_refs WHERE tree_key = ? AND rel_path = ?",
                            (tree_key, item.rel_path),
                        )
                        if blob.symbols:
                            conn.executemany(
                                """INSERT OR REPLACE INTO l2_symbols
                                   (tree_key, rel_path, symbol_id, name, qualified_name, kind, signature,
                                    start_line, end_line, start_byte, end_byte, l1_key)
                                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                                [
                                    (
                                        tree_key,
                                        item.rel_path,
                                        s.symbol_id,
                                        s.name,
                                        s.qualified_name,
                                        s.kind,
                                        s.signature,
                                        s.start_line,
                                        s.end_line,
                                        s.start_byte,
                                        s.end_byte,
                                        blob.l1_key,
                                    )
                                    for s in blob.symbols
                                ],
                            )
                        if blob.refs:
                            conn.executemany(
                                """INSERT OR IGNORE INTO l2_refs
                                   (tree_key, target_name, rel_path, line, ref_kind)
                                   VALUES (?, ?, ?, ?, ?)""",
                                [
                                    (tree_key, r.target_name, item.rel_path, r.line, r.ref_kind)
                                    for r in blob.refs
                                ],
                            )

                    updated_at = _utc_now_iso()
                    snap_digest = hashlib.sha256(
                        f"{tree_key}:{next_gen}:{head_commit}:{updated_at}".encode("utf-8")
                    ).hexdigest()[:12]
                    snap_path = self.snapshots_dir / f"gen-{next_gen:06d}-{snap_digest}.sqlite"
                    new_kv = {
                        "schema_version": str(INDEX_SCHEMA_VERSION),
                        "generation": str(next_gen),
                        "tree_key": tree_key,
                        "head_commit": head_commit,
                        "source_kind": source_kind,
                        "coverage": coverage,
                        "negative_result_authoritative": "1" if (negative_result_authoritative and coverage == "complete") else "0",
                        "prev_dirty_paths_json": json.dumps(sorted(set(prev_dirty_paths)), ensure_ascii=False),
                        "prev_overlay_paths_json": json.dumps(sorted(set(prev_overlay_paths)), ensure_ascii=False),
                        "latest_snapshot_path": str(snap_path),
                        "updated_at": updated_at,
                    }
                    conn.executemany(
                        "INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)",
                        list(new_kv.items()),
                    )
                    conn.commit()
                    # Publish WAL-free sealed immutable snapshot via SQLite online backup API.
                    self._publish_sealed_snapshot(conn, snap_path)
                    self._prune_old_snapshots(keep_path=snap_path)
                    return True, _meta_from_kv(new_kv)
            except (sqlite3.Error, OSError):
                fallback = self.read_meta()
                fallback.coverage = "partial"
                fallback.negative_result_authoritative = False
                return False, fallback

    def _publish_sealed_snapshot(self, src_conn: sqlite3.Connection, snap_path: Path) -> None:
        """Create a WAL-free single-file sealed snapshot (`journal_mode=DELETE`) atomically."""
        tmp_snap = snap_path.with_name(f".{snap_path.name}.{os.getpid()}.{secrets.token_hex(4)}.tmp")
        try:
            with closing(sqlite3.connect(str(tmp_snap))) as dst_conn:
                dst_conn.execute("PRAGMA journal_mode=DELETE")
                src_conn.backup(dst_conn)
                dst_conn.commit()
            os.replace(tmp_snap, snap_path)
        finally:
            tmp_snap.unlink(missing_ok=True)
            for suf in ("-wal", "-shm", "-journal"):
                Path(f"{tmp_snap}{suf}").unlink(missing_ok=True)

    def _prune_old_snapshots(self, *, keep_path: Path) -> None:
        snaps = sorted(
            (
                p
                for p in self.snapshots_dir.iterdir()
                if p.is_file() and not _is_link(p) and p.name.startswith("gen-") and p.name.endswith(".sqlite")
            ),
            key=lambda p: p.name,
            reverse=True,
        )
        kept = 0
        for snap in snaps:
            if snap == keep_path or kept < MAX_SEALED_SNAPSHOTS:
                kept += 1
                continue
            try:
                snap.unlink()
            except OSError:
                pass


def _meta_from_kv(kv: Mapping[str, str]) -> IndexGenerationMeta:
    def _load_list(key: str) -> list[str]:
        raw = kv.get(key, "[]")
        try:
            parsed = json.loads(raw)
            return [str(x) for x in parsed] if isinstance(parsed, list) else []
        except ValueError:
            return []

    gen = 0
    try:
        gen = int(kv.get("generation", "0"))
    except ValueError:
        gen = 0
    coverage = str(kv.get("coverage") or "partial")
    neg_auth = kv.get("negative_result_authoritative") == "1" and coverage == "complete"
    return IndexGenerationMeta(
        generation=gen,
        tree_key=str(kv.get("tree_key") or ""),
        head_commit=str(kv.get("head_commit") or ""),
        source_kind=str(kv.get("source_kind") or "local"),
        coverage=coverage,
        negative_result_authoritative=neg_auth,
        prev_dirty_paths=_load_list("prev_dirty_paths_json"),
        prev_overlay_paths=_load_list("prev_overlay_paths_json"),
        latest_snapshot_path=str(kv.get("latest_snapshot_path") or ""),
        updated_at=str(kv.get("updated_at") or ""),
    )


def find_latest_sealed_snapshot(paths: OhBrosPaths, project_root: Path) -> Path | None:
    """Locate the newest valid WAL-free sealed snapshot for `project_root` without touching WAL DB."""
    snap_dir = repo_snapshots_dir(paths, project_root, create=False)
    if not snap_dir.is_dir() or _is_link(snap_dir):
        return None
    snaps = sorted(
        (
            p
            for p in snap_dir.iterdir()
            if p.is_file() and not _is_link(p) and p.name.startswith("gen-") and p.name.endswith(".sqlite")
        ),
        key=lambda p: p.name,
        reverse=True,
    )
    for snap in snaps:
        # Sealed snapshots MUST NOT have any live WAL/SHM sidecar.
        if Path(f"{snap}-wal").exists() or Path(f"{snap}-shm").exists():
            continue
        return snap
    return None


@contextmanager
def _open_sealed_immutable(snapshot_path: Path) -> Iterator[sqlite3.Connection]:
    """Open ONLY a WAL-free sealed snapshot with `mode=ro&immutable=1` (zero writes, zero WAL locks)."""
    if not snapshot_path.is_file() or _is_link(snapshot_path):
        raise FileNotFoundError(f"sealed_snapshot_missing: {snapshot_path}")
    if Path(f"{snapshot_path}-wal").exists() or Path(f"{snapshot_path}-shm").exists():
        raise ValueError(f"refusing_immutable_on_active_wal: {snapshot_path}")
    uri = f"{snapshot_path.resolve().as_uri()}?mode=ro&immutable=1"
    conn = sqlite3.connect(uri, uri=True, timeout=0.5)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


def query_sealed_snapshot(
    paths: OhBrosPaths,
    project_root: Path,
    query: Mapping[str, Any],
    *,
    cursor_token: str | None = None,
    policy_digest: str = "",
) -> dict[str, Any]:
    """Execute a read-only zero-write query against the latest sealed immutable snapshot."""
    snap_path = find_latest_sealed_snapshot(paths, project_root)
    if snap_path is None:
        return {
            "ok": False,
            "error": "code_index_unavailable",
            "coverage": "partial",
            "negative_result_authoritative": False,
            "items": [],
        }

    op = str(query.get("op") or "").strip()
    if op not in _VALID_QUERY_OPS:
        return {"ok": False, "error": f"unsupported_code_query_op:{op}", "items": []}

    raw_limit = query.get("limit", 50)
    limit = max(1, min(int(raw_limit) if isinstance(raw_limit, int) and not isinstance(raw_limit, bool) else 50, MAX_QUERY_LIMIT))
    q_digest = _query_digest(query)

    with _open_sealed_immutable(snap_path) as conn:
        kv = dict(conn.execute("SELECT key, value FROM meta").fetchall())
        meta = _meta_from_kv(kv)

        after_key: list[Any] | None = None
        if cursor_token:
            try:
                after_key = verify_signed_cursor(
                    paths,
                    cursor_token,
                    expected_generation=meta.generation,
                    expected_tree_key=meta.tree_key,
                    expected_query_digest=q_digest,
                    expected_policy_digest=policy_digest,
                )
            except ValueError as exc:
                return {
                    "ok": False,
                    "error": str(exc),
                    "generation": meta.generation,
                    "tree_key": meta.tree_key,
                    "items": [],
                }

        items: list[dict[str, Any]] = []
        last_item_key: list[Any] | None = None
        has_more = False

        if op == "index_stats":
            file_count = int(conn.execute("SELECT COUNT(*) FROM l2_files WHERE tree_key = ?", (meta.tree_key,)).fetchone()[0])
            sym_count = int(conn.execute("SELECT COUNT(*) FROM l2_symbols WHERE tree_key = ?", (meta.tree_key,)).fetchone()[0])
            ref_count = int(conn.execute("SELECT COUNT(*) FROM l2_refs WHERE tree_key = ?", (meta.tree_key,)).fetchone()[0])
            l1_count = int(conn.execute("SELECT COUNT(*) FROM l1_blobs").fetchone()[0])
            return {
                "ok": True,
                "op": op,
                "generation": meta.generation,
                "tree_key": meta.tree_key,
                "head_commit": meta.head_commit,
                "source_kind": meta.source_kind,
                "coverage": meta.coverage,
                "negative_result_authoritative": meta.negative_result_authoritative,
                "snapshot": snap_path.name,
                "stats": {
                    "files": file_count,
                    "symbols": sym_count,
                    "refs": ref_count,
                    "l1_blobs": l1_count,
                },
            }

        if op == "find_symbol":
            name_q = str(query.get("name") or "").strip()
            kind_q = str(query.get("kind") or "").strip()
            path_prefix = str(query.get("path_prefix") or "").strip()
            match_mode = str(query.get("match") or "substring").strip().lower()
            where = ["tree_key = ?"]
            params: list[Any] = [meta.tree_key]
            if name_q:
                if match_mode == "exact":
                    where.append("(name = ? OR qualified_name = ?)")
                    params.extend([name_q, name_q])
                elif match_mode == "prefix":
                    where.append("(name LIKE ? OR qualified_name LIKE ?)")
                    params.extend([f"{name_q}%", f"{name_q}%"])
                else:
                    where.append("(name LIKE ? OR qualified_name LIKE ?)")
                    params.extend([f"%{name_q}%", f"%{name_q}%"])
            if kind_q:
                where.append("kind = ?")
                params.append(kind_q)
            if path_prefix:
                where.append("rel_path LIKE ?")
                params.append(f"{path_prefix}%")
            if after_key is not None and len(after_key) == 3:
                where.append("(rel_path, start_line, symbol_id) > (?, ?, ?)")
                params.extend([str(after_key[0]), int(after_key[1]), str(after_key[2])])
            rows = conn.execute(
                f"""SELECT rel_path, symbol_id, name, qualified_name, kind, signature,
                           start_line, end_line, start_byte, end_byte
                    FROM l2_symbols
                    WHERE {' AND '.join(where)}
                    ORDER BY rel_path ASC, start_line ASC, symbol_id ASC
                    LIMIT ?""",
                (*params, limit + 1),
            ).fetchall()
            has_more = len(rows) > limit
            page = rows[:limit]
            for r in page:
                items.append(dict(r))
            if page:
                last = page[-1]
                last_item_key = [str(last["rel_path"]), int(last["start_line"]), str(last["symbol_id"])]

        elif op == "find_references":
            symbol = str(query.get("symbol") or query.get("name") or "").strip()
            path_prefix = str(query.get("path_prefix") or "").strip()
            where = ["tree_key = ?"]
            params = [meta.tree_key]
            if symbol:
                where.append("target_name = ?")
                params.append(symbol)
            if path_prefix:
                where.append("rel_path LIKE ?")
                params.append(f"{path_prefix}%")
            if after_key is not None and len(after_key) == 4:
                where.append("(rel_path, line, target_name, ref_kind) > (?, ?, ?, ?)")
                params.extend([str(after_key[0]), int(after_key[1]), str(after_key[2]), str(after_key[3])])
            rows = conn.execute(
                f"""SELECT target_name, rel_path, line, ref_kind
                    FROM l2_refs
                    WHERE {' AND '.join(where)}
                    ORDER BY rel_path ASC, line ASC, target_name ASC, ref_kind ASC
                    LIMIT ?""",
                (*params, limit + 1),
            ).fetchall()
            has_more = len(rows) > limit
            page = rows[:limit]
            for r in page:
                items.append(dict(r))
            if page:
                last = page[-1]
                last_item_key = [str(last["rel_path"]), int(last["line"]), str(last["target_name"]), str(last["ref_kind"])]

        elif op == "file_outline":
            paths_arg = query.get("paths")
            single_path = str(query.get("path") or "").strip()
            target_paths: list[str] = []
            if isinstance(paths_arg, list):
                target_paths.extend(str(p).strip() for p in paths_arg if isinstance(p, str) and p.strip())
            if single_path:
                target_paths.append(single_path)
            where = ["f.tree_key = ?"]
            params = [meta.tree_key]
            if target_paths:
                placeholders = ",".join("?" for _ in target_paths)
                where.append(f"f.rel_path IN ({placeholders})")
                params.extend(target_paths)
            if after_key is not None and len(after_key) == 1:
                where.append("f.rel_path > ?")
                params.append(str(after_key[0]))
            rows = conn.execute(
                f"""SELECT f.rel_path, f.module_name, f.raw_sha256, f.rendered_sha256, f.coverage,
                           b.language, b.line_count, b.byte_size, b.skeleton_text, b.symbols_json, b.raw_imports_json
                    FROM l2_files f
                    JOIN l1_blobs b ON b.l1_key = f.l1_key
                    WHERE {' AND '.join(where)}
                    ORDER BY f.rel_path ASC
                    LIMIT ?""",
                (*params, limit + 1),
            ).fetchall()
            has_more = len(rows) > limit
            page = rows[:limit]
            for r in page:
                items.append(
                    {
                        "rel_path": r["rel_path"],
                        "module_name": r["module_name"],
                        "language": r["language"],
                        "line_count": r["line_count"],
                        "byte_size": r["byte_size"],
                        "raw_sha256": r["raw_sha256"],
                        "rendered_sha256": r["rendered_sha256"],
                        "coverage": r["coverage"],
                        "skeleton_text": r["skeleton_text"],
                        "symbols": json.loads(r["symbols_json"]),
                        "raw_imports": json.loads(r["raw_imports_json"]),
                    }
                )
            if page:
                last_item_key = [str(page[-1]["rel_path"])]

        elif op == "search_files":
            pattern = str(query.get("pattern") or query.get("path_prefix") or "").strip()
            where = ["tree_key = ?"]
            params = [meta.tree_key]
            if pattern:
                where.append("(rel_path LIKE ? OR module_name LIKE ?)")
                params.extend([f"%{pattern}%", f"%{pattern}%"])
            if after_key is not None and len(after_key) == 1:
                where.append("rel_path > ?")
                params.append(str(after_key[0]))
            rows = conn.execute(
                f"""SELECT rel_path, module_name, raw_sha256, rendered_sha256, file_size, coverage
                    FROM l2_files
                    WHERE {' AND '.join(where)}
                    ORDER BY rel_path ASC
                    LIMIT ?""",
                (*params, limit + 1),
            ).fetchall()
            has_more = len(rows) > limit
            page = rows[:limit]
            for r in page:
                items.append(dict(r))
            if page:
                last_item_key = [str(page[-1]["rel_path"])]

        next_cursor: str | None = None
        if has_more and last_item_key is not None:
            next_cursor = encode_signed_cursor(
                paths,
                generation=meta.generation,
                tree_key=meta.tree_key,
                query_digest=q_digest,
                policy_digest=policy_digest,
                last_key=last_item_key,
            )

        return {
            "ok": True,
            "op": op,
            "generation": meta.generation,
            "tree_key": meta.tree_key,
            "head_commit": meta.head_commit,
            "coverage": meta.coverage,
            "negative_result_authoritative": meta.negative_result_authoritative,
            "items": items,
            "has_more": has_more,
            "next_cursor": next_cursor,
        }


def purge_repo_code_index(paths: OhBrosPaths, project_root: Path) -> bool:
    """Best-effort cleanup helper for a repo's code index directory."""
    idx_dir = repo_index_dir(paths, project_root, create=False)
    if not idx_dir.exists() or _is_link(idx_dir):
        return False
    try:
        shutil.rmtree(idx_dir)
        return True
    except OSError:
        return False


__all__ = [
    "CodeIndexStore",
    "DEFAULT_CURSOR_TTL_S",
    "DEFAULT_QUERY_AUTH_TTL_S",
    "ExtractedRef",
    "ExtractedSymbol",
    "INDEX_SCHEMA_VERSION",
    "IndexGenerationMeta",
    "L1BlobRecord",
    "L2FileUpsert",
    "PARSER_VERSION",
    "RESOLVER_VERSION",
    "decode_code_query_token",
    "encode_code_query_token",
    "encode_signed_cursor",
    "find_latest_sealed_snapshot",
    "make_l1_key",
    "publish_query_auth",
    "purge_repo_code_index",
    "query_auth_path",
    "query_sealed_snapshot",
    "repo_index_db_path",
    "repo_index_dir",
    "repo_index_key",
    "repo_snapshots_dir",
    "verify_query_auth",
    "verify_signed_cursor",
]
