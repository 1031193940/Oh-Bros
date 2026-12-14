"""Native Perforce workspace detection, bounded queries, and safe path mapping."""

from __future__ import annotations

import os
import re
import shutil
import stat
import subprocess
import sys
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

_CREATE_NO_WINDOW = 0x08000000 if sys.platform == "win32" else 0
_UNESC = {"25": "%", "40": "@", "23": "#", "2A": "*", "2a": "*"}
_HUNK_RE = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")
_DIFF_HDR_P4 = re.compile(r"^==== (//.+?(?:#\S+)?) - (.+?) ====(?: \(([^()]*)\))?$")
_DIFF_HDR_P4_REV = re.compile(r"^==== (//.+#\S+) - (.+?) ====(?: \(([^()]*)\))?$")
_DIFF_HDR = re.compile(r"^==== (.+?) - (.+?) ====(?: \((.*)\))?$")
_HINTS = (".p4config", "p4config.txt", ".p4ignore", ".p4settings")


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


def _run_p4(cwd: Path, args: Sequence[str], *, stdin_text: str | None = None, timeout: float = 10.0) -> subprocess.CompletedProcess[str]:
    payload = None if stdin_text is None else stdin_text.encode("utf-8")
    if sys.platform == "win32":
        raw = subprocess.run(["p4", *args], cwd=str(cwd), capture_output=True, timeout=timeout, creationflags=_CREATE_NO_WINDOW, input=payload)
    else:
        raw = subprocess.run(["p4", *args], cwd=str(cwd), capture_output=True, timeout=timeout, input=payload)
    return subprocess.CompletedProcess(raw.args, raw.returncode, (raw.stdout or b"").decode("utf-8", errors="replace"), (raw.stderr or b"").decode("utf-8", errors="replace"))


_DEFAULT_RUN_P4 = _run_p4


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


def _safe_rel(rel: str) -> str | None:
    if not rel or "\r" in rel or "\n" in rel or rel.startswith("-") or any(ch in rel for ch in "*?[") or "..." in rel.replace("\\", "/"):
        return None
    norm = rel.replace("\\", "/")
    if norm.startswith("/") or (len(norm) >= 2 and norm[1] == ":"):
        return None
    parts = [p for p in norm.split("/") if p not in ("", ".")]
    return None if (not parts or any(p == ".." or p.startswith("-") for p in parts)) else "/".join(parts)


def resolve_p4_where_paths(project_root: Path, specs: Sequence[str], *, timeout: float = 10.0) -> dict[str, Path]:
    clean = [s for s in specs if s and "\r" not in s and "\n" not in s]
    if not clean:
        return {}
    try:
        res = _run_p4(project_root, ["-d", str(project_root), "-x", "-", "-ztag", "where"], stdin_text="\n".join(clean) + "\n", timeout=timeout)
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError):
        return {}
    out: dict[str, Path] = {}
    if res.returncode != 0:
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
    where = resolve_p4_where_paths(project_root, specs, timeout=timeout)
    for entry in entries:
        local = where.get(entry.client_file) or where.get(entry.depot_file)
        rel = None if local is None else safe_p4_rel_path(project_root, resolved, local)
        if local is not None and rel is not None:
            entry.local_path, entry.rel_path = local, rel
    return entries, True


def inspect_p4_concrete_paths(project_root: Path, rel_paths: Sequence[str], *, timeout: float = 10.0) -> dict[str, dict[str, str]]:
    mapping: dict[str, str] = {}
    lines: list[str] = []
    for rel in rel_paths:
        safe = _safe_rel(rel)
        if safe is None:
            continue
        spec = "./" + escape_p4_path(safe)
        mapping[spec] = mapping[safe] = safe
        lines.append(spec)
    if not lines:
        return {}
    try:
        res = _run_p4(project_root, ["-d", str(project_root), "-x", "-", "-ztag", "fstat"], stdin_text="\n".join(lines) + "\n", timeout=timeout)
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError):
        return {}
    out: dict[str, dict[str, str]] = {}
    try:
        resolved = Path(os.path.realpath(project_root))
    except OSError:
        resolved = Path(os.path.abspath(project_root))
    wanted = set(mapping.values())
    fold = (lambda s: s.lower()) if sys.platform == "win32" else (lambda s: s)
    wanted_fold = {fold(rel): rel for rel in wanted}
    for rec in parse_ztag_records(res.stdout or ""):
        matched = None
        local = rec.get("path")
        if local:
            mapped_rel = safe_p4_rel_path(project_root, resolved, Path(unescape_p4_path(local)))
            if mapped_rel is None or fold(mapped_rel) not in wanted_fold:
                continue
            matched = wanted_fold[fold(mapped_rel)]
        else:
            best = ""
            for cand in (rec.get("clientFile"), rec.get("depotFile")):
                if not cand:
                    continue
                posix = unescape_p4_path(cand.replace("\\", "/"))
                for rel in wanted:
                    key = fold(rel)
                    if (fold(posix) == key or fold(posix).endswith("/" + key)) and len(rel) > len(best):
                        best = rel
            matched = best or None
        if matched:
            out[matched] = rec
    return out


def _split_p4_diff(text: str, rels: Sequence[str], project_root: Path) -> dict[str, tuple[str, bool]]:
    try:
        resolved = Path(os.path.realpath(project_root))
    except OSError:
        resolved = Path(os.path.abspath(project_root))
    wanted = [r.replace("\\", "/") for r in rels]
    fold = (lambda s: s.lower()) if sys.platform == "win32" else (lambda s: s)
    wanted_fold = {fold(rel): rel for rel in wanted}
    result: dict[str, tuple[str, bool]] = {}
    current, body, old_left, new_left, in_hunk = None, [], 0, 0, False
    header_note = ""

    def flush() -> None:
        nonlocal current, body, header_note
        if current is None:
            return
        blob = "\n".join(body)
        is_binary = "binary" in header_note.lower() or "\0" in blob
        if not is_binary:
            for line in body:
                if line.startswith(("+", "-", " ")) and not line.startswith(("---", "+++")):
                    continue
                if re.match(r"^Binary files .* differ$", line) or re.match(r"^\*\*\*\* .* \(binary\)$", line):
                    is_binary = True
                    break
        result[current] = (blob, is_binary)
        current, body, header_note = None, [], ""

    for line in text.split("\n"):
        header = None if in_hunk and (old_left > 0 or new_left > 0) else (
            _DIFF_HDR_P4.match(line) or _DIFF_HDR.match(line)
        )
        if header:
            flush()
            local = unescape_p4_path(header.group(2))
            mapped = safe_p4_rel_path(project_root, resolved, Path(local))
            if mapped is None or fold(mapped) not in wanted_fold:
                alt = _DIFF_HDR_P4_REV.match(line)
                if alt is not None:
                    header = alt
                    local = unescape_p4_path(header.group(2))
                    mapped = safe_p4_rel_path(project_root, resolved, Path(local))
            current = wanted_fold[fold(mapped)] if mapped is not None and fold(mapped) in wanted_fold else None
            header_note = header.group(3) or ""
            body, in_hunk, old_left, new_left = [line], False, 0, 0
            continue
        if current is None:
            continue
        body.append(line)
        m = _HUNK_RE.match(line)
        if m:
            old_left = int(m.group(2) if m.group(2) is not None else "1")
            new_left = int(m.group(4) if m.group(4) is not None else "1")
            in_hunk = True
            continue
        if in_hunk and (old_left > 0 or new_left > 0) and not line.startswith("\\"):
            if line.startswith("+"):
                new_left = max(0, new_left - 1)
            elif line.startswith("-"):
                old_left = max(0, old_left - 1)
            else:
                old_left, new_left = max(0, old_left - 1), max(0, new_left - 1)
            in_hunk = old_left > 0 or new_left > 0
    flush()
    return result


def diff_p4_files(project_root: Path, files: Sequence[str], *, force_unopened: bool = False, max_bytes: int | None = None, timeout: float = 10.0, raise_on_error: bool = False) -> dict[str, tuple[str, bool]]:
    safe_files, lines = [], []
    for rel in files:
        safe = _safe_rel(rel)
        if safe is None:
            continue
        safe_files.append(safe)
        lines.append("./" + escape_p4_path(safe))
    if not lines:
        return {}
    args = ["-d", str(project_root), "-x", "-", "diff", *(["-f"] if force_unopened else []), "-du"]
    try:
        res = _run_p4(project_root, args, stdin_text="\n".join(lines) + "\n", timeout=timeout)
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError) as exc:
        if raise_on_error:
            raise subprocess.SubprocessError("p4 diff failed") from exc
        return {}
    if raise_on_error and res.returncode != 0:
        raise subprocess.SubprocessError("p4 diff failed")
    text = (res.stdout or "").replace("\r\n", "\n")
    if max_bytes is not None and len(text.encode("utf-8")) > max_bytes:
        text = text.encode("utf-8")[:max_bytes].decode("utf-8", errors="replace")
    return _split_p4_diff(text, safe_files, project_root)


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
