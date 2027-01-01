"""Native Perforce workspace detection, bounded queries, and safe path mapping."""

from __future__ import annotations

import os
import re
import shutil
import stat
import subprocess
import sys
import threading
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

_CREATE_NO_WINDOW = 0x08000000 if sys.platform == "win32" else 0
_UNESC = {"25": "%", "40": "@", "23": "#", "2A": "*", "2a": "*"}
_HUNK_RE = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")
_DIFF_HDR_P4 = re.compile(r"^==== (//.+?(?:#\S+)?) - (.+?) ====(?: \(([^()]*)\))?$")
_DIFF_HDR_P4_REV = re.compile(r"^==== (//.+#\S+) - (.+?) ====(?: \(([^()]*)\))?$")
_DIFF_HDR = re.compile(r"^==== (.+?) - (.+?) ====(?: \((.*)\))?$")
_DIFF_HDR_ANY = re.compile(r"^==== (.+) ====(?: \((.*)\))?$")
_BIN_FILES_RE = re.compile(r"^Binary files (.+?) and (.+?) differ$")
_BIN_STAR_RE = re.compile(r"^\*\*\*\* (.+?) \(binary\)$")
_PRELUDE_PREFIXES = (
    "index ", "old mode ", "new mode ", "new file mode ", "deleted file mode ",
    "similarity index ", "rename from ", "rename to ",
)
_PAREN_SUFFIX_RE = re.compile(r"^(.*\S)\s+\([^()]*\)$")
_TS_BODY = (
    r"(?:"
    r"\d{4}[-/]\d{1,2}[-/]\d{1,2}[ T]\d{1,2}:\d{2}:\d{2}(?:\.\d+)?"
    r"(?:\s*(?:[+-]\d{4}|[+-]\d{2}:?\d{2}|Z|UTC|GMT))?"
    r"|[A-Z][a-z]{2}\s+[A-Z][a-z]{2}\s+\d{1,2}\s+\d{1,2}:\d{2}:\d{2}"
    r"(?:\s+(?:[+-]\d{4}|[+-]\d{2}:?\d{2}))?\s+\d{4}"
    r")"
)
_TS_FULL_RE = re.compile(r"^" + _TS_BODY + r"$")
_TS_SUFFIX_RE = re.compile(r"\s+" + _TS_BODY + r"\s*$")
_C_ESCAPES = {
    "a": 0x07, "b": 0x08, "f": 0x0C, "n": 0x0A, "r": 0x0D,
    "t": 0x09, "v": 0x0B, "\\": 0x5C, '"': 0x22,
}
_HINTS = (".p4config", "p4config.txt", ".p4ignore", ".p4settings")


class P4DiffParseError(subprocess.SubprocessError, ValueError):
    """Raised when p4 diff output cannot be parsed or verified safely."""


@dataclass
class _P4DiffResult:
    sections: dict[str, tuple[str, bool]] = field(default_factory=dict)
    unparsed: bool = False
    unmatched_paths: set[str] = field(default_factory=set)
    duplicate_paths: set[str] = field(default_factory=set)
    ambiguous_paths: set[str] = field(default_factory=set)
    unterminated: bool = False
    truncated: bool = False


@dataclass
class P4WorkspaceInfo:
    is_p4: bool
    client_root: Path | None = None
    client_name: str | None = None
    server_address: str | None = None
    user_name: str | None = None
    case_insensitive: bool = False
    error: str | None = None


@dataclass
class P4OpenedEntry:
    depot_file: str
    client_file: str
    action: str
    have_rev: str | None = None
    change: str = "default"
    file_type: str = ""
    moved_file: str | None = None
    local_path: Path | None = None
    rel_path: str | None = None


def _p4_clean_env() -> dict[str, str]:
    """Return a clean environment for `p4` invocations stripping P4MERGE/P4DIFF/P4DIFFUNICODE/P4PAGER."""
    env = os.environ.copy()
    for key in list(env):
        if key.upper() in {"P4MERGE", "P4DIFF", "P4DIFFUNICODE", "P4PAGER"}:
            del env[key]
    return env


def _run_p4(cwd: Path, args: Sequence[str], *, stdin_text: str | None = None, timeout: float = 10.0) -> subprocess.CompletedProcess[str]:
    payload = None if stdin_text is None else stdin_text.encode("utf-8")
    env = _p4_clean_env()
    if sys.platform == "win32":
        raw = subprocess.run(["p4", *args], cwd=str(cwd), env=env, capture_output=True, timeout=timeout, creationflags=_CREATE_NO_WINDOW, input=payload)
    else:
        raw = subprocess.run(["p4", *args], cwd=str(cwd), env=env, capture_output=True, timeout=timeout, input=payload)
    return subprocess.CompletedProcess(raw.args, raw.returncode, (raw.stdout or b"").decode("utf-8", errors="replace"), (raw.stderr or b"").decode("utf-8", errors="replace"))


_DEFAULT_RUN_P4 = _run_p4


def _run_p4_diff_bytes(
    project_root: Path, args: Sequence[str], *, stdin_text: str, timeout: float
) -> subprocess.CompletedProcess[bytes]:
    env = _p4_clean_env()
    payload = stdin_text.encode("utf-8")
    if sys.platform == "win32":
        raw = subprocess.run(
            ["p4", *args], cwd=str(project_root), env=env, capture_output=True,
            timeout=timeout, creationflags=_CREATE_NO_WINDOW, input=payload,
        )
    else:
        raw = subprocess.run(
            ["p4", *args], cwd=str(project_root), env=env, capture_output=True,
            timeout=timeout, input=payload,
        )
    stdout = raw.stdout if isinstance(raw.stdout, bytes) else (raw.stdout or "").encode("utf-8")
    stderr = raw.stderr if isinstance(raw.stderr, bytes) else (raw.stderr or "").encode("utf-8")
    return subprocess.CompletedProcess(raw.args, raw.returncode, stdout, stderr)


def escape_p4_path(path: str) -> str:
    return path.replace("%", "%25").replace("@", "%40").replace("#", "%23").replace("*", "%2A")


def unescape_p4_path(path: str) -> str:
    out, i = [], 0
    while i < len(path):
        if path[i] == "%" and path[i + 1 : i + 3] in _UNESC:
            out.append(_UNESC[path[i + 1 : i + 3]])
            i += 3
        else:
            out.append(path[i])
            i += 1
    return "".join(out)


def parse_ztag_records(stdout: str) -> list[dict[str, str]]:
    records: list[dict[str, str]] = []
    cur: dict[str, str] = {}
    for raw in stdout.splitlines():
        line = raw.rstrip("\r")
        if not line.strip():
            if cur:
                records.append(cur)
                cur = {}
            continue
        if line.startswith("... "):
            key, _, value = line[4:].partition(" ")
            if key:
                cur[key] = value
    if cur:
        records.append(cur)
    return records


def _link(path: Path) -> bool:
    try:
        st = os.lstat(path)
    except OSError:
        return False
    return stat.S_ISLNK(st.st_mode) or (sys.platform == "win32" and bool(getattr(st, "st_file_attributes", 0) & 0x0400))


def _canon(path: Path | str) -> str:
    raw = os.fspath(path)
    try:
        return os.path.normcase(os.path.realpath(raw))
    except OSError:
        return os.path.normcase(os.path.abspath(raw))


def _inside(inner: Path | str, outer: Path | str, *, equal: bool) -> bool:
    inner_c, outer_c = _canon(inner), _canon(outer)
    return (equal and inner_c == outer_c) or (inner_c != outer_c and inner_c.startswith(outer_c.rstrip("\\/") + os.sep))


def safe_p4_rel_path(project_root: Path, project_resolved: Path, candidate_local: Path) -> str | None:
    try:
        if ".." in Path(os.fspath(candidate_local)).parts:
            return None
        cand = Path(candidate_local)
        if not cand.is_absolute():
            cand = project_root / cand
        rel = Path(os.path.abspath(cand)).relative_to(Path(os.path.abspath(project_root)))
    except (OSError, ValueError):
        try:
            rel = Path(_canon(candidate_local)).relative_to(Path(_canon(project_resolved)))
        except (OSError, ValueError):
            return None
    if not rel.parts or any(p in ("", ".", "..") for p in rel.parts):
        return None
    cur = project_root
    for part in rel.parts:
        cur = cur / part
        if _link(cur):
            try:
                if not _inside(os.path.realpath(cur), project_resolved, equal=True):
                    return None
            except OSError:
                return None
    return rel.as_posix() if _inside(cur, project_resolved, equal=False) or _inside(cur, project_root, equal=False) else None


def _has_ancestor(start: Path, names: Sequence[str]) -> bool:
    try:
        start = Path(os.path.realpath(start))
    except OSError:
        start = Path(os.path.abspath(start))
    try:
        cur = start if start.is_dir() else start.parent
    except OSError:
        cur = start
    seen: set[str] = set()
    while True:
        key = os.path.normcase(os.fspath(cur))
        if key in seen:
            return False
        seen.add(key)
        for name in names:
            try:
                os.stat(cur / name)
                return True
            except OSError:
                pass
        if cur.parent == cur:
            return False
        cur = cur.parent


def has_p4_workspace_hint(project_root: Path) -> bool:
    if os.environ.get("P4CLIENT") or os.environ.get("P4PORT"):
        return True
    names = list(_HINTS)
    cfg = (os.environ.get("P4CONFIG") or "").strip()
    return _has_ancestor(project_root, names + ([cfg] if cfg else []))


def detect_p4_workspace(project_root: Path, *, timeout: float = 3.0) -> P4WorkspaceInfo:
    try:
        if not project_root.is_dir():
            return P4WorkspaceInfo(False)
    except OSError:
        return P4WorkspaceInfo(False)
    if not has_p4_workspace_hint(project_root):
        if _run_p4 is _DEFAULT_RUN_P4 and shutil.which("p4") is None:
            return P4WorkspaceInfo(False)
        try:
            st = _run_p4(project_root, ["-d", str(project_root), "set", "-q"], timeout=min(1.5, timeout))
        except (FileNotFoundError, subprocess.TimeoutExpired, OSError) as exc:
            return P4WorkspaceInfo(False, error=str(exc))
        env = {}
        for line in ((st.stdout or "") + "\n" + (st.stderr or "")).splitlines():
            if "=" in line:
                k, _, rest = line.strip().partition("=")
                env[k.strip()] = rest.split(" (", 1)[0].strip()
        cfg, port = env.get("P4CONFIG", ""), env.get("P4PORT", "")
        if not env.get("P4CLIENT") and not (port and port.lower() != "perforce:1666") and not (cfg and _has_ancestor(project_root, [cfg])):
            return P4WorkspaceInfo(False)
    try:
        info_res = _run_p4(project_root, ["-d", str(project_root), "-ztag", "info"], timeout=timeout)
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError) as exc:
        return P4WorkspaceInfo(False, error=str(exc))
    blob = (info_res.stdout or "") + "\n" + (info_res.stderr or "")
    if info_res.returncode != 0 or "*unknown*" in blob.lower():
        return P4WorkspaceInfo(False, error=blob.strip() or f"p4 info rc={info_res.returncode}")
    recs = parse_ztag_records(info_res.stdout or "")
    info = recs[0] if recs else {}
    root_raw, name = info.get("clientRoot") or "", info.get("clientName") or None
    if not root_raw or "*unknown*" in root_raw or (name and "*unknown*" in name):
        return P4WorkspaceInfo(False, error="p4 client root unknown")
    try:
        resolved = Path(os.path.realpath(project_root))
    except OSError:
        resolved = Path(os.path.abspath(project_root))
    if root_raw.lower() == "null":
        try:
            wh = _run_p4(project_root, ["-d", str(project_root), "-ztag", "where", "."], timeout=timeout)
        except (FileNotFoundError, subprocess.TimeoutExpired, OSError) as exc:
            return P4WorkspaceInfo(False, error=str(exc))
        mapped = [r for r in parse_ztag_records(wh.stdout or "") if "unmap" not in r and r.get("path")]
        if wh.returncode != 0 or not mapped:
            return P4WorkspaceInfo(False, error="clientRoot is null and p4 where did not map project_root")
        client_root = resolved
    else:
        client_root = Path(root_raw)
        if not _inside(resolved, client_root, equal=True):
            return P4WorkspaceInfo(False, error="project_root is outside clientRoot")
    return P4WorkspaceInfo(True, client_root, name, info.get("serverAddress") or None, info.get("userName") or None, (info.get("caseHandling") or "").lower() in {"insensitive", "hybrid"})


def detect_p4_repo(project_root: Path, *, timeout: float = 3.0) -> tuple[bool, Path | None, str | None]:
    info = detect_p4_workspace(project_root, timeout=timeout)
    return info.is_p4, info.client_root, info.client_name


def _safe_rel(rel: str, *, allow_concrete: bool = False) -> str | None:
    if not rel or "\0" in rel or "\r" in rel or "\n" in rel:
        return None
    norm = rel.replace("\\", "/")
    if "..." in norm:
        return None
    if norm.startswith("/") or (len(norm) >= 2 and norm[1] == ":"):
        return None
    parts = [p for p in norm.split("/") if p not in ("", ".")]
    if not parts:
        return None
    for part in parts:
        if part == ".." or ":" in part:
            return None
        if not allow_concrete and (part.startswith("-") or any(ch in part for ch in "*?[")):
            return None
    return "/".join(parts)


def _casefold(text: str) -> str:
    return text.casefold()


def _make_folder(case_insensitive: bool | None) -> Callable[[str], str]:
    return _casefold if (bool(case_insensitive) or sys.platform == "win32") else (lambda text: text)


def _strip_rev(spec: str) -> str:
    return spec.split("#", 1)[0] if "#" in spec else spec


def _dedup(items: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        if item not in seen:
            seen.add(item)
            out.append(item)
    return out


def build_p4_depot_map(
    opened: Sequence[P4OpenedEntry],
    inspected: Mapping[str, Mapping[str, str]],
    wanted: Sequence[str],
    *,
    case_insensitive: bool,
) -> dict[str, str]:
    fold = _make_folder(case_insensitive)
    wanted_by_fold: dict[str, list[str]] = {}
    for rel in wanted:
        if not rel:
            continue
        norm = rel.replace("\\", "/")
        bucket = wanted_by_fold.setdefault(fold(norm), [])
        if rel not in bucket:
            bucket.append(rel)
    mapping: dict[str, str] = {}

    def target_for(rel_path: str | None) -> str | None:
        if not rel_path:
            return None
        bucket = wanted_by_fold.get(fold(rel_path.replace("\\", "/")))
        if not bucket:
            return None
        if len(bucket) > 1:
            raise P4DiffParseError("ambiguous depot mapping")
        return bucket[0]

    def bind(spec: str | None, target: str | None) -> None:
        if not spec or not target:
            return
        stripped = _strip_rev(spec)
        if not stripped:
            return
        key = fold(stripped)
        prev = mapping.get(key)
        if prev is not None and prev != target:
            raise P4DiffParseError("ambiguous depot mapping")
        mapping[key] = target

    for entry in opened:
        target = target_for(entry.rel_path)
        if target is None:
            continue
        bind(entry.depot_file, target)
        bind(entry.client_file, target)
    for rel, rec in inspected.items():
        target = target_for(rel)
        if target is None or not isinstance(rec, Mapping):
            continue
        bind(rec.get("depotFile"), target)
        bind(rec.get("clientFile"), target)
    return mapping


def probe_p4_local_path(
    project_root: Path,
    project_resolved: Path,
    rel: str,
    *,
    is_blocked: Callable[[str], bool] | None = None,
) -> Literal["regular", "missing", "directory", "blocked"]:
    if not rel or "\0" in rel or "\r" in rel or "\n" in rel:
        return "blocked"
    norm = rel.replace("\\", "/")
    if norm.startswith("/") or (len(norm) >= 2 and norm[1] == ":"):
        return "blocked"
    parts = [p for p in norm.split("/") if p not in ("", ".")]
    if not parts or any(p == ".." for p in parts):
        return "blocked"
    cur = project_root
    last_index = len(parts) - 1
    for index, part in enumerate(parts):
        if is_blocked is not None and is_blocked(part):
            return "blocked"
        cur = cur / part
        if not _inside(cur, project_resolved, equal=True):
            return "blocked"
        try:
            st = os.lstat(cur)
        except (FileNotFoundError, NotADirectoryError):
            return "missing"
        if stat.S_ISLNK(st.st_mode) or (
            sys.platform == "win32" and bool(getattr(st, "st_file_attributes", 0) & 0x0400)
        ):
            return "blocked"
        if index < last_index:
            continue
        if stat.S_ISDIR(st.st_mode):
            return "directory"
        if stat.S_ISREG(st.st_mode):
            return "regular"
        return "blocked"
    return "blocked"


def resolve_p4_where_paths(
    project_root: Path,
    specs: Sequence[str],
    *,
    timeout: float = 10.0,
    raise_on_error: bool = False,
) -> dict[str, Path]:
    clean = [s for s in specs if s and "\r" not in s and "\n" not in s]
    if not clean:
        return {}
    try:
        res = _run_p4(project_root, ["-d", str(project_root), "-x", "-", "-ztag", "where"], stdin_text="\n".join(clean) + "\n", timeout=timeout)
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError) as exc:
        if raise_on_error:
            raise P4DiffParseError("p4 where failed") from exc
        return {}
    out: dict[str, Path] = {}
    if res.returncode != 0:
        if raise_on_error:
            raise P4DiffParseError("p4 where failed")
        return out
    for rec in parse_ztag_records(res.stdout or ""):
        local = rec.get("path")
        if "unmap" in rec or not local:
            continue
        for key in (rec.get("clientFile"), rec.get("depotFile"), local):
            if key:
                out[key] = Path(local)
    return out


def list_p4_opened(project_root: Path, *, timeout: float = 10.0) -> tuple[list[P4OpenedEntry], bool]:
    try:
        res = _run_p4(project_root, ["-d", str(project_root), "-ztag", "opened", "..."], timeout=timeout)
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError):
        return [], False
    blob = (res.stdout or "") + "\n" + (res.stderr or "")
    if "File(s) not opened on this client" in blob:
        return [], True
    if res.returncode != 0:
        return [], False
    entries: list[P4OpenedEntry] = []
    specs: list[str] = []
    for rec in parse_ztag_records(res.stdout or ""):
        depot, client = rec.get("depotFile", ""), rec.get("clientFile", "")
        spec = client or depot
        if not spec or "\r" in spec or "\n" in spec:
            continue
        specs.append(spec)
        entries.append(P4OpenedEntry(depot, client, rec.get("action", ""), rec.get("haveRev") or None, rec.get("change") or "default", rec.get("type", ""), rec.get("movedFile") or None))
    try:
        resolved = Path(os.path.realpath(project_root))
    except OSError:
        resolved = Path(os.path.abspath(project_root))
    if specs:
        try:
            where = resolve_p4_where_paths(project_root, specs, timeout=timeout, raise_on_error=True)
        except (P4DiffParseError, subprocess.SubprocessError, OSError):
            return [], False
    else:
        where = {}
    for entry in entries:
        local = where.get(entry.client_file) or where.get(entry.depot_file)
        rel = None if local is None else safe_p4_rel_path(project_root, resolved, local)
        if local is not None and rel is not None:
            entry.local_path, entry.rel_path = local, rel
    return entries, True


def _p4_fstat_error_benign(stdout: str, stderr: str) -> bool:
    """Missing files and paths outside the client root are not hard fstat failures."""
    markers = ("no such file(s)", "not under client's root")
    err_lines = [line.strip() for line in stderr.splitlines() if line.strip()]
    if err_lines:
        return all(any(marker in line.lower() for marker in markers) for line in err_lines)
    return any(marker in stdout.lower() for marker in markers)


def inspect_p4_concrete_paths(
    project_root: Path,
    rel_paths: Sequence[str],
    *,
    timeout: float = 10.0,
    case_insensitive: bool | None = None,
    raise_on_error: bool = False,
) -> dict[str, dict[str, str]]:
    mapping: dict[str, str] = {}
    lines: list[str] = []
    for rel in rel_paths:
        safe = _safe_rel(rel, allow_concrete=True)
        if safe is None:
            continue
        spec = "./" + escape_p4_path(safe)
        mapping[spec] = mapping[safe] = safe
        lines.append(spec)
    if not lines:
        return {}
    try:
        res = _run_p4(project_root, ["-d", str(project_root), "-x", "-", "-ztag", "fstat"], stdin_text="\n".join(lines) + "\n", timeout=timeout)
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError) as exc:
        if raise_on_error:
            raise P4DiffParseError("p4 fstat failed") from exc
        return {}
    if res.returncode != 0 and raise_on_error and not _p4_fstat_error_benign(res.stdout or "", res.stderr or ""):
        raise P4DiffParseError("p4 fstat failed")
    out: dict[str, dict[str, str]] = {}
    try:
        resolved = Path(os.path.realpath(project_root))
    except OSError:
        resolved = Path(os.path.abspath(project_root))
    wanted = set(mapping.values())
    fold = _make_folder(case_insensitive)
    wanted_fold: dict[str, set[str]] = {}
    for rel in wanted:
        wanted_fold.setdefault(fold(rel), set()).add(rel)
    for rec in parse_ztag_records(res.stdout or ""):
        matched_set: set[str] = set()
        local = rec.get("path")
        if local:
            mapped_rel = safe_p4_rel_path(project_root, resolved, Path(unescape_p4_path(local)))
            if mapped_rel is None:
                continue
            matched_set = wanted_fold.get(fold(mapped_rel), set())
        if not matched_set and not local:
            best = ""
            for cand in (rec.get("clientFile"), rec.get("depotFile")):
                if not cand:
                    continue
                posix = unescape_p4_path(cand.replace("\\", "/"))
                for rel in sorted(wanted):
                    key = fold(rel)
                    if (fold(posix) == key or fold(posix).endswith("/" + key)) and len(rel) > len(best):
                        best = rel
            if best:
                matched_set = {best}
        if len(matched_set) == 1:
            out[next(iter(matched_set))] = rec
    return out


def _decode_c_quoted_path(value: str) -> str | None:
    out = bytearray()
    i = 1
    n = len(value)
    closed = False
    while i < n:
        ch = value[i]
        if ch == '"':
            closed = True
            i += 1
            break
        if ch == "\\":
            i += 1
            if i >= n:
                return None
            esc = value[i]
            if esc in _C_ESCAPES:
                out.append(_C_ESCAPES[esc])
                i += 1
            elif esc in "01234567":
                start = i
                while i < n and i < start + 3 and value[i] in "01234567":
                    i += 1
                val = int(value[start:i], 8)
                if val > 0xFF:
                    return None
                out.append(val)
            else:
                return None
            continue
        out.extend(ch.encode("utf-8", errors="replace"))
        i += 1
    if not closed:
        return None
    if i < n and not value[i].isspace():
        return None
    try:
        decoded = out.decode("utf-8")
    except UnicodeDecodeError:
        return None
    if not decoded or "\0" in decoded or "\r" in decoded or "\n" in decoded:
        return None
    return decoded


def _extract_unified_path_candidates(header_value: str) -> list[str]:
    value = header_value
    if not value or "\0" in value or "\r" in value or "\n" in value:
        return []
    if value.startswith('"'):
        decoded = _decode_c_quoted_path(value)
        return [decoded] if decoded else []
    candidates: list[str] = []
    if "\t" in value:
        first = value.split("\t", 1)[0]
        if first:
            candidates.append(first)
        if value.count("\t") >= 2:
            before_last, _sep, last = value.rpartition("\t")
            if before_last and _TS_FULL_RE.match(last.strip()) and before_last not in candidates:
                candidates.append(before_last)
        return _dedup(candidates)
    match = _TS_SUFFIX_RE.search(value)
    if match and match.start() > 0:
        prefix = value[: match.start()]
        if prefix:
            candidates.append(prefix)
    candidates.append(value)
    return _dedup(candidates)


def _extract_unified_path(header_value: str) -> str | None:
    candidates = _extract_unified_path_candidates(header_value)
    return candidates[0] if candidates else None


def _header_rhs_candidates(right: str) -> list[str]:
    out = [right] if right else []
    match = _PAREN_SUFFIX_RE.match(right)
    if match:
        stripped = match.group(1).rstrip()
        if stripped and stripped not in out:
            out.append(stripped)
    return out


def _local_lookup(
    raw_paths: Sequence[str],
    project_root: Path,
    project_resolved: Path,
    wanted_fold: Mapping[str, set[str]],
    fold_key: Callable[[str], str],
) -> tuple[set[str], set[str]]:
    matches: set[str] = set()
    mapped_rels: set[str] = set()
    seen_candidates: set[str] = set()
    for raw in raw_paths:
        if not raw:
            continue
        for cand in (raw, unescape_p4_path(raw)):
            if cand in seen_candidates:
                continue
            seen_candidates.add(cand)
            if not cand or "\0" in cand or "\r" in cand or "\n" in cand:
                continue
            try:
                mapped = safe_p4_rel_path(project_root, project_resolved, Path(cand))
            except (OSError, ValueError):
                mapped = None
            if mapped is None:
                continue
            mapped_rels.add(mapped)
            targets = wanted_fold.get(fold_key(mapped))
            if targets:
                matches.update(targets)
    return matches, mapped_rels


def _depot_lookup(
    raw_paths: Sequence[str],
    wanted_fold: Mapping[str, set[str]],
    fold_key: Callable[[str], str],
    depot_map: Mapping[str, str],
    depot_conflicts: Mapping[str, set[str]],
) -> tuple[set[str], bool, set[str]]:
    matches: set[str] = set()
    ambiguous = False
    mapped_nonwanted: set[str] = set()
    seen_variants: set[str] = set()
    for raw in raw_paths:
        if not raw:
            continue
        stripped = _strip_rev(raw)
        variants = (raw, unescape_p4_path(raw), stripped, unescape_p4_path(stripped))
        for variant in variants:
            if not variant or variant in seen_variants:
                continue
            seen_variants.add(variant)
            key = fold_key(variant)
            if key in depot_conflicts:
                ambiguous = True
                for conflict_val in depot_conflicts[key]:
                    targets = wanted_fold.get(fold_key(conflict_val.replace("\\", "/")))
                    if targets:
                        matches.update(targets)
                continue
            val = depot_map.get(key)
            if val is None:
                continue
            targets = wanted_fold.get(fold_key(val.replace("\\", "/")))
            if targets:
                matches.update(targets)
                if len(targets) > 1:
                    ambiguous = True
            else:
                mapped_nonwanted.add(val)
    if len(matches) > 1:
        ambiguous = True
    return matches, ambiguous, mapped_nonwanted


@dataclass
class _UnifiedResolution:
    target: str | None = None
    matches: set[str] = field(default_factory=set)
    ambiguous: bool = False
    invalid: bool = False
    unmatched: bool = False
    labels: set[str] = field(default_factory=set)


def _is_null_path(path: str) -> bool:
    return path.casefold() in {"/dev/null", "nul"}


def _resolve_unified_pair_paths(
    old_candidates: Sequence[str],
    new_candidates: Sequence[str],
    *,
    wanted_fold: Mapping[str, set[str]],
    fold_key: Callable[[str], str],
    project_root: Path,
    project_resolved: Path,
    depot_map: Mapping[str, str],
    depot_conflicts: Mapping[str, set[str]],
) -> _UnifiedResolution:
    old_list = [p for p in old_candidates if p]
    new_list = [p for p in new_candidates if p]
    if not old_list or not new_list:
        return _UnifiedResolution(invalid=True)
    old_primary, new_primary = old_list[0], new_list[0]
    old_missing = _is_null_path(old_primary)
    new_missing = _is_null_path(new_primary)
    if old_missing and new_missing:
        return _UnifiedResolution(invalid=True)

    old_variants: list[str] = []
    if not old_missing:
        old_variants.extend(old_list)
        if old_primary.startswith("a/") and (new_missing or new_primary.startswith("b/")):
            for cand in old_list:
                if cand.startswith("a/") and len(cand) > 2:
                    old_variants.append(cand[2:])
    new_variants: list[str] = []
    if not new_missing:
        new_variants.extend(new_list)
        if new_primary.startswith("b/") and (old_missing or old_primary.startswith("a/")):
            for cand in new_list:
                if cand.startswith("b/") and len(cand) > 2:
                    new_variants.append(cand[2:])
    old_variants = _dedup(old_variants)
    new_variants = _dedup(new_variants)

    def eval_local(paths: Sequence[str]) -> tuple[set[str], bool, set[str]]:
        matches, mapped = _local_lookup(paths, project_root, project_resolved, wanted_fold, fold_key)
        return matches, len(matches) > 1, mapped

    def eval_depot(paths: Sequence[str]) -> tuple[set[str], bool, set[str]]:
        return _depot_lookup(paths, wanted_fold, fold_key, depot_map, depot_conflicts)

    if new_missing:
        if old_primary.startswith("//"):
            matches, amb, labels = eval_depot(old_variants)
        else:
            matches, amb, labels = eval_local(old_variants)
        if amb or len(matches) > 1:
            return _UnifiedResolution(matches=matches, ambiguous=True, labels=labels or {old_primary})
        if len(matches) == 1:
            target = next(iter(matches))
            return _UnifiedResolution(target=target, matches={target})
        return _UnifiedResolution(unmatched=True, labels=labels or {old_primary})
    if old_missing:
        if new_primary.startswith("//"):
            matches, amb, labels = eval_depot(new_variants)
        else:
            matches, amb, labels = eval_local(new_variants)
        if amb or len(matches) > 1:
            return _UnifiedResolution(matches=matches, ambiguous=True, labels=labels or {new_primary})
        if len(matches) == 1:
            target = next(iter(matches))
            return _UnifiedResolution(target=target, matches={target})
        return _UnifiedResolution(unmatched=True, labels=labels or {new_primary})

    if new_primary.startswith("//"):
        new_matches, new_amb, new_labels = eval_depot(new_variants)
    else:
        new_matches, new_amb, new_labels = eval_local(new_variants)
    if new_amb or len(new_matches) > 1:
        return _UnifiedResolution(matches=new_matches, ambiguous=True, labels=new_labels or {new_primary})
    if not new_matches:
        return _UnifiedResolution(unmatched=True, labels=new_labels or {new_primary})
    new_target = next(iter(new_matches))
    if old_primary.startswith("//"):
        old_matches, old_amb, _old_labels = eval_depot(old_variants)
    else:
        old_matches, old_amb, _old_labels = eval_local(old_variants)
    if old_amb or (old_matches and old_matches != new_matches):
        combined = old_matches | new_matches
        return _UnifiedResolution(matches=combined, ambiguous=True, labels=combined)
    return _UnifiedResolution(target=new_target, matches={new_target})


def _record_unmatched(result: _P4DiffResult, labels: Iterable[str]) -> None:
    added = False
    for label in sorted(labels):
        if not label:
            continue
        text = label.replace("\r", "").replace("\n", "")
        if not text:
            continue
        result.unmatched_paths.add(text[:200])
        added = True
    if not added:
        result.unmatched_paths.add("?")


def _split_p4_diff_detailed(
    text: str,
    rels: Sequence[str],
    project_root: Path,
    *,
    depot_to_rel: Mapping[str, str] | None = None,
    case_insensitive: bool | None = None,
    truncated: bool = False,
) -> _P4DiffResult:
    result = _P4DiffResult(truncated=truncated)
    try:
        project_resolved = Path(os.path.realpath(project_root))
    except OSError:
        project_resolved = Path(os.path.abspath(project_root))
    fold_key = _make_folder(case_insensitive)
    wanted_fold: dict[str, set[str]] = {}
    for rel in rels:
        norm = rel.replace("\\", "/")
        if not norm:
            continue
        wanted_fold.setdefault(fold_key(norm), set()).add(norm)
    depot_map: dict[str, str] = {}
    depot_conflicts: dict[str, set[str]] = {}
    for key, value in (depot_to_rel or {}).items():
        if not isinstance(key, str) or not isinstance(value, str):
            continue
        norm_key = fold_key(_strip_rev(key))
        prev = depot_map.get(norm_key)
        if prev is not None and prev != value:
            depot_conflicts.setdefault(norm_key, set()).update((prev, value))
        else:
            depot_map[norm_key] = value

    section_open = False
    current_rel: str | None = None
    has_p4_header = False
    has_unified_pair = False
    pending_old_header: tuple[str, str] | None = None
    pending_diff_prelude = False
    saw_hunk = False
    binary_notice = False
    old_left = 0
    new_left = 0
    in_hunk = False
    body: list[str] = []
    seen_rels: set[str] = set()

    def flush() -> None:
        nonlocal section_open, current_rel, has_p4_header, has_unified_pair
        nonlocal pending_diff_prelude, saw_hunk, binary_notice, old_left, new_left, in_hunk
        if not section_open:
            return
        blob = "".join(body)
        is_binary = binary_notice or ("\0" in blob)
        if not is_binary and not saw_hunk:
            result.unparsed = True
        elif current_rel is not None:
            if current_rel in seen_rels or current_rel in result.sections:
                result.duplicate_paths.add(current_rel)
                result.sections.pop(current_rel, None)
                seen_rels.add(current_rel)
            else:
                result.sections[current_rel] = (blob, is_binary)
                seen_rels.add(current_rel)
        section_open = False
        current_rel = None
        has_p4_header = False
        has_unified_pair = False
        pending_diff_prelude = False
        saw_hunk = False
        binary_notice = False
        old_left = 0
        new_left = 0
        in_hunk = False
        body.clear()

    def apply_resolution(res: _UnifiedResolution) -> str | None:
        if res.invalid:
            result.unparsed = True
            return None
        if res.ambiguous:
            result.ambiguous_paths.update(res.matches or res.labels or {"?"})
            return None
        if res.unmatched:
            _record_unmatched(result, res.labels)
            return None
        return res.target

    def classify_binary(
        files_match: re.Match[str] | None,
        star_match: re.Match[str] | None,
    ) -> _UnifiedResolution | None:
        if files_match is not None:
            left_cands = _extract_unified_path_candidates(files_match.group(1))
            right_cands = _extract_unified_path_candidates(files_match.group(2))
            if not left_cands or not right_cands:
                return None
            return _resolve_unified_pair_paths(
                left_cands, right_cands,
                wanted_fold=wanted_fold, fold_key=fold_key,
                project_root=project_root, project_resolved=project_resolved,
                depot_map=depot_map, depot_conflicts=depot_conflicts,
            )
        if star_match is None:
            return None
        cands = _extract_unified_path_candidates(star_match.group(1))
        if not cands:
            return None
        labels: set[str]
        if cands[0].startswith("//"):
            matches, amb, labels = _depot_lookup(
                cands, wanted_fold, fold_key, depot_map, depot_conflicts
            )
        else:
            matches, labels = _local_lookup(
                cands, project_root, project_resolved, wanted_fold, fold_key
            )
            amb = len(matches) > 1
        if amb or len(matches) > 1:
            return _UnifiedResolution(matches=matches, ambiguous=True, labels=set(labels) or {cands[0]})
        if len(matches) == 1:
            target = next(iter(matches))
            return _UnifiedResolution(target=target, matches={target})
        return _UnifiedResolution(unmatched=True, labels=set(labels) or {cands[0]})

    text_ends_nl = text.endswith("\n")
    raw_lines = text.split("\n")
    if text_ends_nl:
        raw_lines = raw_lines[:-1]
    line_count = len(raw_lines)
    for index, raw_line in enumerate(raw_lines):
        ended_nl = text_ends_nl or index < line_count - 1
        syntax = raw_line[:-1] if (ended_nl and raw_line.endswith("\r")) else raw_line
        part = raw_line + ("\n" if ended_nl else "")

        if pending_old_header is not None and not syntax.startswith("+++ "):
            result.unparsed = True
            pending_old_header = None

        if in_hunk and (old_left > 0 or new_left > 0):
            if section_open:
                body.append(part)
            if syntax.startswith("\\"):
                pass
            elif syntax.startswith("-"):
                if old_left > 0:
                    old_left -= 1
                else:
                    result.unparsed = True
            elif syntax.startswith("+"):
                if new_left > 0:
                    new_left -= 1
                else:
                    result.unparsed = True
            elif syntax.startswith(" "):
                if old_left > 0 and new_left > 0:
                    old_left -= 1
                    new_left -= 1
                else:
                    result.unparsed = True
            elif syntax == "":
                if old_left > 0 and new_left > 0:
                    old_left -= 1
                    new_left -= 1
                else:
                    result.unparsed = True
            else:
                result.unparsed = True
            in_hunk = old_left > 0 or new_left > 0
            continue

        if pending_old_header is not None:
            pending_part, pending_syntax = pending_old_header
            pending_old_header = None
            old_candidates = _extract_unified_path_candidates(pending_syntax[4:])
            new_candidates = _extract_unified_path_candidates(syntax[4:])
            if not old_candidates or not new_candidates:
                result.unparsed = True
                continue
            attach_aux = False
            if section_open and has_p4_header and not has_unified_pair and not saw_hunk:
                old_primary_c = old_candidates[0]
                new_primary_c = new_candidates[0]
                old_miss_c = _is_null_path(old_primary_c)
                new_miss_c = _is_null_path(new_primary_c)
                new_vars = list(new_candidates)
                if not new_miss_c and new_primary_c.startswith("b/") and (
                    old_miss_c or old_primary_c.startswith("a/")
                ):
                    for cand in new_candidates:
                        if cand.startswith("b/") and len(cand) > 2:
                            new_vars.append(cand[2:])
                new_vars = _dedup(new_vars)
                if new_primary_c.startswith("//"):
                    n_matches, _n_amb, _n_labels = _depot_lookup(
                        new_vars, wanted_fold, fold_key, depot_map, depot_conflicts
                    )
                else:
                    n_matches, _n_labels = _local_lookup(
                        new_vars, project_root, project_resolved, wanted_fold, fold_key
                    )
                attach_aux = not (n_matches and n_matches != {current_rel})
            if attach_aux:
                body.append(pending_part)
                body.append(part)
                has_unified_pair = True
                pending_diff_prelude = False
                aux_res = _resolve_unified_pair_paths(
                    old_candidates, new_candidates,
                    wanted_fold=wanted_fold, fold_key=fold_key,
                    project_root=project_root, project_resolved=project_resolved,
                    depot_map=depot_map, depot_conflicts=depot_conflicts,
                )
                if aux_res.ambiguous:
                    result.ambiguous_paths.update(aux_res.matches or aux_res.labels or {"?"})
                    current_rel = None
                elif aux_res.invalid:
                    result.unparsed = True
                elif aux_res.matches and current_rel is not None and aux_res.matches != {current_rel}:
                    result.ambiguous_paths.update(aux_res.matches | {current_rel})
                    current_rel = None
                    result.unparsed = True
                continue
            flush()
            section_open = True
            current_rel = None
            has_p4_header = False
            has_unified_pair = True
            pending_diff_prelude = False
            saw_hunk = False
            binary_notice = False
            old_left = 0
            new_left = 0
            in_hunk = False
            body.clear()
            body.append(pending_part)
            body.append(part)
            resolution = _resolve_unified_pair_paths(
                old_candidates, new_candidates,
                wanted_fold=wanted_fold, fold_key=fold_key,
                project_root=project_root, project_resolved=project_resolved,
                depot_map=depot_map, depot_conflicts=depot_conflicts,
            )
            current_rel = apply_resolution(resolution)
            continue

        if syntax.startswith("diff "):
            already_prelude = pending_diff_prelude
            flush()
            if already_prelude:
                result.unparsed = True
            pending_diff_prelude = True
            continue

        header_match = _DIFF_HDR_ANY.match(syntax)
        if header_match is not None:
            flush()
            inner = header_match.group(1)
            note = header_match.group(2) or ""
            section_open = True
            current_rel = None
            has_p4_header = True
            has_unified_pair = False
            pending_diff_prelude = False
            saw_hunk = False
            binary_notice = "binary" in note.lower()
            old_left = 0
            new_left = 0
            in_hunk = False
            body.clear()
            body.append(part)
            union: set[str] = set()
            mapped_unmatched: set[str] = set()
            raw_labels: list[str] = []
            search_start = 0
            while True:
                pos = inner.find(" - ", search_start)
                if pos < 0:
                    break
                search_start = pos + 1
                left = inner[:pos]
                right = inner[pos + 3:]
                if not left or not right:
                    continue
                if right not in raw_labels:
                    raw_labels.append(right)
                split_matches: set[str] = set()
                split_mapped: set[str] = set()
                for rhs in _header_rhs_candidates(right):
                    matches, mapped = _local_lookup(
                        [rhs], project_root, project_resolved, wanted_fold, fold_key
                    )
                    split_matches.update(matches)
                    split_mapped.update(mapped)
                if left.startswith("//"):
                    d_matches, d_amb, d_labels = _depot_lookup(
                        [left], wanted_fold, fold_key, depot_map, depot_conflicts
                    )
                    if d_amb:
                        result.ambiguous_paths.update(d_matches or d_labels or {left})
                        continue
                    if d_matches and split_matches and d_matches != split_matches:
                        result.ambiguous_paths.update(d_matches | split_matches)
                        continue
                    if d_matches and not split_matches and split_mapped:
                        _record_unmatched(result, split_mapped)
                        continue
                union.update(split_matches)
                mapped_unmatched.update(split_mapped)
            if len(union) == 1:
                current_rel = next(iter(union))
            elif len(union) > 1:
                result.ambiguous_paths.update(union)
            elif mapped_unmatched:
                _record_unmatched(result, mapped_unmatched)
            elif raw_labels:
                _record_unmatched(result, raw_labels[:1])
            else:
                _record_unmatched(result, [inner])
            continue

        if pending_diff_prelude and syntax.startswith(_PRELUDE_PREFIXES):
            continue

        if syntax.startswith("--- "):
            pending_old_header = (part, syntax)
            continue

        if syntax.startswith("+++ "):
            result.unparsed = True
            continue

        hunk_match = _HUNK_RE.match(syntax)
        if hunk_match is not None:
            if not section_open:
                result.unparsed = True
                continue
            body.append(part)
            old_raw = hunk_match.group(2)
            new_raw = hunk_match.group(4)
            if (old_raw is not None and len(old_raw) > 12) or (new_raw is not None and len(new_raw) > 12):
                result.unparsed = True
                continue
            try:
                old_left = int(old_raw) if old_raw is not None else 1
                new_left = int(new_raw) if new_raw is not None else 1
            except ValueError:
                result.unparsed = True
                continue
            saw_hunk = True
            in_hunk = old_left > 0 or new_left > 0
            continue

        if syntax.startswith("@@"):
            if section_open:
                body.append(part)
            result.unparsed = True
            continue

        if syntax.startswith("\\"):
            if section_open:
                body.append(part)
            if not (section_open and saw_hunk):
                result.unparsed = True
            continue

        binary_files = _BIN_FILES_RE.match(syntax)
        binary_star = _BIN_STAR_RE.match(syntax) if binary_files is None else None
        if binary_files is not None or binary_star is not None:
            attach = (
                section_open
                and not saw_hunk
                and not binary_notice
                and (has_p4_header or has_unified_pair)
            )
            if attach:
                notice = classify_binary(binary_files, binary_star)
                if notice is not None and current_rel is not None:
                    same_target = (
                        not notice.ambiguous
                        and not notice.invalid
                        and notice.matches == {current_rel}
                    )
                    if not same_target:
                        attach = False
                        if notice.ambiguous or (bool(notice.matches) and current_rel in notice.matches):
                            result.ambiguous_paths.update(notice.matches or set(notice.labels) or {"?"})
                        elif not notice.matches:
                            result.unparsed = True
                            _record_unmatched(result, notice.labels)
                elif notice is not None and (notice.matches or notice.ambiguous):
                    attach = False
            if attach:
                body.append(part)
                binary_notice = True
                continue
            flush()
            section_open = True
            current_rel = None
            has_p4_header = False
            has_unified_pair = False
            pending_diff_prelude = False
            saw_hunk = False
            binary_notice = True
            old_left = 0
            new_left = 0
            in_hunk = False
            body.clear()
            body.append(part)
            if binary_files is not None:
                left_cands = _extract_unified_path_candidates(binary_files.group(1))
                right_cands = _extract_unified_path_candidates(binary_files.group(2))
                if left_cands and right_cands:
                    resolution = _resolve_unified_pair_paths(
                        left_cands, right_cands,
                        wanted_fold=wanted_fold, fold_key=fold_key,
                        project_root=project_root, project_resolved=project_resolved,
                        depot_map=depot_map, depot_conflicts=depot_conflicts,
                    )
                    current_rel = apply_resolution(resolution)
                else:
                    result.unparsed = True
            else:
                assert binary_star is not None
                cands = _extract_unified_path_candidates(binary_star.group(1))
                if not cands:
                    result.unparsed = True
                elif cands[0].startswith("//"):
                    matches, amb, labels = _depot_lookup(
                        cands, wanted_fold, fold_key, depot_map, depot_conflicts
                    )
                    if amb or len(matches) > 1:
                        result.ambiguous_paths.update(matches or labels or {cands[0]})
                    elif len(matches) == 1:
                        current_rel = next(iter(matches))
                    else:
                        _record_unmatched(result, labels or {cands[0]})
                else:
                    matches, labels = _local_lookup(
                        cands, project_root, project_resolved, wanted_fold, fold_key
                    )
                    if len(matches) > 1:
                        result.ambiguous_paths.update(matches)
                    elif len(matches) == 1:
                        current_rel = next(iter(matches))
                    else:
                        _record_unmatched(result, labels or {cands[0]})
            continue

        if syntax == "":
            continue

        if section_open and not saw_hunk and syntax.startswith(("index ", "old mode ", "new mode ")):
            body.append(part)
            continue

        if section_open:
            body.append(part)
        result.unparsed = True

    eof_unterminated = (
        pending_old_header is not None
        or pending_diff_prelude
        or (section_open and in_hunk and (old_left > 0 or new_left > 0))
    )
    if eof_unterminated:
        result.unterminated = True
    if truncated:
        return result
    if section_open and not eof_unterminated:
        flush()
    return result


def _split_p4_diff(
    text: str,
    rels: Sequence[str],
    project_root: Path,
    *,
    depot_to_rel: Mapping[str, str] | None = None,
    case_insensitive: bool | None = None,
) -> dict[str, tuple[str, bool]]:
    return _split_p4_diff_detailed(
        text, rels, project_root, depot_to_rel=depot_to_rel, case_insensitive=case_insensitive
    ).sections


def _safe_reason_paths(paths: Iterable[str], *, limit: int = 8) -> list[str]:
    out: list[str] = []
    for raw in sorted({p for p in paths if isinstance(p, str)}):
        clean = _safe_rel(raw, allow_concrete=True)
        if clean is None:
            continue
        if len(clean) > 160:
            clean = clean[:160]
        if clean not in out:
            out.append(clean)
        if len(out) >= limit:
            break
    return out


def _diff_parse_error(result: _P4DiffResult, text: str) -> P4DiffParseError:
    reasons: list[str] = []
    if result.truncated:
        reasons.append("truncated output")
    if result.unparsed:
        reasons.append("unparsed output")
    if result.unterminated:
        reasons.append("unterminated section")
    for label, values in (
        ("ambiguous", result.ambiguous_paths),
        ("duplicate", result.duplicate_paths),
        ("unmatched", result.unmatched_paths),
    ):
        safe_paths = _safe_reason_paths(values)
        if safe_paths:
            reasons.append(f"{label}: {', '.join(safe_paths)}")
        elif values:
            reasons.append(label)
    if text.strip() and not result.sections:
        reasons.append("no matching sections")
    if not reasons:
        reasons.append("invalid diff output")
    return P4DiffParseError("p4 diff parse error: " + "; ".join(reasons))


def diff_p4_files(
    project_root: Path,
    files: Sequence[str],
    *,
    force_unopened: bool = False,
    max_bytes: int | None = None,
    timeout: float = 10.0,
    raise_on_error: bool = False,
    depot_to_rel: Mapping[str, str] | None = None,
    case_insensitive: bool | None = None,
) -> dict[str, tuple[str, bool]]:
    if max_bytes is not None and max_bytes < 0:
        if raise_on_error:
            raise P4DiffParseError("max_bytes must be non-negative")
        return {}
    safe_files: list[str] = []
    lines: list[str] = []
    unsafe = False
    for rel in files:
        safe = _safe_rel(rel, allow_concrete=True)
        if safe is None:
            unsafe = True
            continue
        safe_files.append(safe)
        lines.append("./" + escape_p4_path(safe))
    if unsafe and raise_on_error:
        raise P4DiffParseError("unsafe concrete p4 path")
    if not lines:
        return {}
    args = ["-d", str(project_root), "-x", "-", "diff", *(["-f"] if force_unopened else []), "-du"]
    stdin_text = "\n".join(lines) + "\n"
    res: subprocess.CompletedProcess[bytes] | subprocess.CompletedProcess[str]
    try:
        if _run_p4 is _DEFAULT_RUN_P4:
            res = _run_p4_diff_bytes(project_root, args, stdin_text=stdin_text, timeout=timeout)
        else:
            res = _run_p4(project_root, args, stdin_text=stdin_text, timeout=timeout)
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError) as exc:
        if raise_on_error:
            raise P4DiffParseError("p4 diff failed") from exc
        return {}
    if res.returncode != 0:
        if raise_on_error:
            raise P4DiffParseError("p4 diff failed")
        return {}
    stdout_value = res.stdout
    if isinstance(stdout_value, bytes):
        raw_bytes = stdout_value
    else:
        raw_bytes = (stdout_value or "").encode("utf-8")
    truncated = max_bytes is not None and len(raw_bytes) > max_bytes
    if truncated:
        if raise_on_error:
            raise P4DiffParseError("p4 diff output truncated")
        assert max_bytes is not None
        text = raw_bytes[:max_bytes].decode("utf-8", errors="replace")
    else:
        text = raw_bytes.decode("utf-8", errors="replace")
    result = _split_p4_diff_detailed(
        text,
        safe_files,
        project_root,
        depot_to_rel=depot_to_rel,
        case_insensitive=case_insensitive,
        truncated=truncated,
    )
    if raise_on_error:
        if (
            (text.strip() and not result.sections)
            or result.unparsed
            or result.unmatched_paths
            or result.duplicate_paths
            or result.ambiguous_paths
            or result.unterminated
            or result.truncated
        ):
            raise _diff_parse_error(result, text)
    return result.sections


def print_p4_revision_bytes(project_root: Path, depot_or_client_spec: str, rev: str | None = None, *, max_bytes: int | None = None, timeout: float = 10.0) -> tuple[bytes | None, bool]:
    spec = depot_or_client_spec
    if not spec or "\r" in spec or "\n" in spec or spec.startswith("-") or (rev and ("\r" in rev or "\n" in rev)):
        return None, False
    if rev and "#" not in spec:
        spec = f"{spec}#{rev}"
    proc: subprocess.Popen[bytes] | None = None
    timer: threading.Timer | None = None
    data, limit = b"", None if max_bytes is None else max(0, int(max_bytes))
    cap = None if limit is None else limit + 1
    try:
        if sys.platform == "win32":
            proc = subprocess.Popen(["p4", "-d", str(project_root), "print", "-q", spec], cwd=str(project_root), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, creationflags=_CREATE_NO_WINDOW)
        else:
            proc = subprocess.Popen(["p4", "-d", str(project_root), "print", "-q", spec], cwd=str(project_root), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        if proc.stdout is None:
            return None, False
        timer = threading.Timer(max(0.0, timeout), proc.kill)
        timer.daemon = True
        timer.start()
        while cap is None or len(data) < cap:
            chunk = proc.stdout.read(65536 if cap is None else min(65536, cap - len(data)))
            if not chunk:
                break
            data += chunk
        truncated = limit is not None and len(data) > limit
        if truncated:
            try:
                if proc.poll() is None:
                    proc.kill()
            except OSError:
                pass
            return data[:limit], True
        if proc.wait(timeout=max(0.1, timeout)) != 0:
            return None, False
        return data, False
    except (OSError, subprocess.SubprocessError, ValueError):
        return None, False
    finally:
        if timer is not None:
            timer.cancel()
        if proc is not None:
            try:
                if proc.poll() is None:
                    proc.kill()
                proc.wait(timeout=5)
            except (OSError, subprocess.SubprocessError):
                pass
            if proc.stdout is not None:
                try:
                    proc.stdout.close()
                except OSError:
                    pass
