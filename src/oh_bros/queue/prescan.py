"""Read-only queue estimates and isolation diffs. All stored lines refer to the old tree."""

from __future__ import annotations

import ast
import difflib
import hashlib
import json
import os
import re
import subprocess
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any

from oh_bros.queue import MAX_PRESCAN_FILES
from oh_bros.workspace import perforce
from oh_bros.workspace.isolation import is_reparse_or_symlink

Scope = dict[str, Any]
_MANIFEST = "base_manifest.json"
_IO_ERRORS = (OSError, ValueError, subprocess.SubprocessError)
_GIT_OID = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?")


@dataclass(frozen=True)
class PrescanResult:
    scopes: list[Scope]
    base_fingerprint: str
    dirty: bool
    walk_truncated: bool
    reason: str = ""


@dataclass(frozen=True)
class Measurement:
    scopes: list[Scope]
    empty_diff: bool


class MeasurementError(RuntimeError):
    """No reliable diff. Callers must retain the previous occupancy."""


def _scope(kind: str, path: str = "", key: str = "", start: int | None = None, end: int | None = None) -> Scope:
    return dict(scope_kind=kind, relpath=path, symbol_key=key, start_line=start, end_line=end, source="estimated")


def _git(root: Path, *args: str) -> bytes:
    return subprocess.run(
        ["git", "--no-optional-locks", *args], cwd=root, capture_output=True, check=True, timeout=30,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    ).stdout


def _git_head(root: Path) -> str:
    if _git(root, "rev-parse", "--show-prefix").strip():
        raise ValueError("expected a Git worktree root")
    return _git(root, "rev-parse", "--verify", "HEAD^{commit}").decode("ascii").strip()


def _git_dirty(root: Path) -> bool:
    return bool(_git(root, "status", "--porcelain=v1", "-z", "--untracked-files=all", "--ignore-submodules=none"))


def _local(root: Path, rel: str) -> Path:
    path = Path(rel)
    if not path.parts or path.anchor or ".." in path.parts or "\\" in rel or path.as_posix() != rel:
        raise ValueError(f"invalid relative path {rel!r}")
    current = root
    for part in path.parts:
        current /= part
        if is_reparse_or_symlink(current):
            raise ValueError(f"linked path {rel!r}")
    return current


def _walk(root: Path) -> Iterator[str]:
    def fail(exc: OSError) -> None:
        raise exc

    for current, dirs, files in root.walk(on_error=fail):
        for name in dirs + files:
            if is_reparse_or_symlink(current / name):
                raise ValueError("linked snapshot entry")
        for name in files:
            yield (current / name).relative_to(root).as_posix()


def _have_digest(rows: list[tuple[str, str, str]]) -> str:
    return "p4:" + hashlib.sha256(json.dumps(sorted(rows), separators=(",", ":")).encode()).hexdigest()


def _p4_index(root: Path) -> tuple[list[str], str, bool]:
    def query(*args: str) -> str:
        result = perforce._run_p4(root, args, timeout=30)
        if result.returncode or result.stderr.strip() or "\ufffd" in result.stdout:
            raise ValueError("incomplete p4 query")
        return result.stdout

    rows = []
    for row in perforce.parse_ztag_records(query("-ztag", "have", "...")):
        local = row.get("path") or row.get("clientFile")
        rel = perforce.safe_p4_rel_path(root, root, Path(local)) if local else None
        if not rel or not row.get("depotFile") or not row.get("haveRev", "").isdigit():
            raise ValueError("invalid p4 have record")
        rows.append((rel, row["depotFile"], row["haveRev"]))
    if not rows or len({r[0] for r in rows}) != len(rows):
        raise ValueError("missing or ambiguous p4 have records")
    opened, reliable = perforce.list_p4_opened(root)
    dirty = not reliable or bool(opened) or any(query("diff", flag, "...").strip() for flag in ("-se", "-sd"))
    return [r[0] for r in rows], _have_digest(rows), dirty


def _inventory(root: Path, vcs: str | None) -> tuple[list[str], str, bool]:
    if not root.is_dir():
        raise ValueError("missing project root")
    if vcs is None:
        if (root / ".git").exists():
            vcs = "git"
        elif perforce.detect_p4_repo(root)[0] or perforce.has_p4_workspace_hint(root):
            vcs = "p4"
        else:
            vcs = "snapshot"
    if vcs == "git":
        head = _git_head(root)
        files = _git(root, "ls-files", "-z").decode().split("\0")
        return sorted(set(files) - {""}), head, _git_dirty(root) or head != _git_head(root)
    if vcs == "p4":
        return _p4_index(root)
    if vcs == "snapshot":
        return list(_walk(root)), "", True
    raise ValueError("unknown VCS")


@dataclass(frozen=True)
class _Block:
    key: str
    start: int
    end: int
    header: bool = False
    signature: str = ""
    is_import: bool = False

    def scope(self, path: str) -> Scope:
        return _scope("module_header_span" if self.header else "symbol_span", path, self.key, self.start, self.end)


@dataclass
class _Structure:
    blocks: list[_Block] = field(default_factory=list)
    reads: dict[int, set[str]] = field(default_factory=dict)

    def dependencies(self, path: str, start: int, end: int) -> list[Scope]:
        keys = {key for line, refs in self.reads.items() if start <= line <= end for key in refs}
        return [_scope("public_sig_read", path, key) for key in sorted(keys)]


def _module(path: str) -> str:
    name = str(PurePosixPath(path.removeprefix("src/")).with_suffix("")).replace("/", ".")
    return name.removesuffix(".__init__")


def _python(path: str, text: str) -> _Structure:
    module = _module(path)
    tree = ast.parse(text)
    result = _Structure()
    imports: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            prefix = node.module or ""
            if node.level:
                package = module.split(".")
                up = node.level - int(path.endswith("__init__.py"))
                prefix = ".".join(filter(None, [*package[:len(package) - up], prefix]))
            for alias in node.names:
                key = f"{prefix}.{alias.name}".strip(".")
                imports[alias.asname or alias.name] = key
                result.reads.setdefault(node.lineno, set()).add(key)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                imports[alias.asname or alias.name.split(".")[0]] = alias.name if alias.asname else alias.name.split(".")[0]

    def visit(body: list[ast.stmt], owner: str) -> None:
        for stmt in body:
            end = stmt.end_lineno or stmt.lineno
            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                start = min([stmt.lineno, *(d.lineno for d in stmt.decorator_list)])
                key = f"{owner}.{stmt.name}"
                # Exclude implementation and line numbers from signature comparisons.
                signature = ast.dump(type(stmt)(**{**vars(stmt), "body": []}))
                header = isinstance(stmt, ast.ClassDef)
                if header:
                    first = stmt.body[0]
                    first_line = min([first.lineno, *(d.lineno for d in getattr(first, "decorator_list", []))])
                    end = max(stmt.lineno, first_line - 1)
                    visit(stmt.body, key)
                result.blocks.append(_Block(key, start, end, header, signature))
            elif owner == module and isinstance(stmt, (ast.Import, ast.ImportFrom, ast.Assign, ast.AnnAssign)):
                if isinstance(stmt, (ast.Import, ast.ImportFrom)):
                    names = [a.asname or a.name for a in stmt.names]
                    is_import = True
                else:
                    targets = stmt.targets if isinstance(stmt, ast.Assign) else [stmt.target]
                    names = [n.id for t in targets for n in ast.walk(t) if isinstance(n, ast.Name)]
                    is_import = False
                for name in names:
                    result.blocks.append(_Block(f"{owner}.{name}", stmt.lineno, end, True, is_import=is_import))

    visit(tree.body, module)
    defined = {b.key for b in result.blocks}
    for node in ast.walk(tree):
        if isinstance(node, (ast.Attribute, ast.Name)) and isinstance(node.ctx, ast.Load):
            parts = []
            base: ast.expr = node
            while isinstance(base, ast.Attribute):
                parts.append(base.attr)
                base = base.value
            if isinstance(base, ast.Call):
                base = base.func
            if not isinstance(base, ast.Name):
                continue
            if base.id in {"self", "cls"}:
                owner = next((b.key.rpartition(".")[0] for b in result.blocks
                              if not b.header and b.start <= node.lineno <= b.end), module)
            else:
                if base.id not in imports and f"{module}.{base.id}" not in defined:
                    continue
                owner = imports.get(base.id, f"{module}.{base.id}")
            key = ".".join([owner, *reversed(parts)])
            result.reads.setdefault(node.lineno, set()).add(key.removeprefix("src."))
    return result


_JS = {".ts", ".tsx", ".js", ".jsx", ".mjs", ".cjs"}
_DECL = re.compile(
    r"^\s*(?:export\s+)?(?:default\s+)?(?:public\s+|private\s+|static\s+|async\s+)*"
    r"(?:(?:function\s*\*?\s+|class\s+)(?P<name>[\w$]+)|"
    r"(?:const|let|var)\s+(?P<arrow>[\w$]+)\s*=\s*(?:async\s*)?\([^)]*\)\s*(?::[^=]+)?=>|"
    r"(?P<method>[\w$]+)\s*\([^)]*\)\s*(?::[^{]+)?\s*\{)"
)


def _text_structure(path: str, text: str) -> _Structure:
    result = _Structure()
    module = _module(path)
    lines = text.splitlines()
    if PurePosixPath(path).suffix.lower() not in _JS:
        headings = [(i, line.strip("# ")) for i, line in enumerate(lines, 1) if re.match(r"^#+\s+\S", line)]
        for i, (start, title) in enumerate(headings):
            end = headings[i + 1][0] - 1 if i + 1 < len(headings) else len(lines)
            result.blocks.append(_Block(f"{module}.{title}", start, end))
        return result

    names: dict[str, str] = {}
    owner, class_end = module, 0
    skip_until = 0
    for i, line in enumerate(lines, 1):
        if i > class_end:
            owner = module
        if match := re.search(r"""import\s+(\{[^}]+\}|\*\s+as\s+\w+)\s*from\s*['"]([^'"]+)""", line):
            spec = match[2]
            if spec.startswith("."):
                spec = os.path.normpath(PurePosixPath(path).parent / spec).replace("\\", "/")
            target = _module(spec) if "." in PurePosixPath(spec).name else spec.removeprefix("src/").replace("/", ".")
            for imported in match[1].strip("{}").split(","):
                pair = imported.strip().split(" as ")
                names[pair[-1]] = target if pair[0] == "*" else f"{target}.{pair[0]}"
                result.reads.setdefault(i, set()).add(names[pair[-1]])
        for name in re.findall(r"\b([\w$]+(?:\.[\w$]+)*)\s*\(", line):
            first, dot, rest = name.partition(".")
            result.reads.setdefault(i, set()).add(names.get(first, f"{module}.{first}") + dot + rest)
        if i <= skip_until:
            continue
        decl = _DECL.match(line)
        if decl and decl["method"] not in {"if", "for", "while", "switch", "catch"}:
            key = f"{owner}.{decl['name'] or decl['arrow'] or decl['method']}"
            signature, brace, _ = line.partition("{")
            end = i
            if brace:
                depth = line.count("{") - line.count("}")
                while depth > 0 and end < len(lines):
                    depth += lines[end].count("{") - lines[end].count("}")
                    end += 1
                if depth != 0:
                    raise ValueError("unbalanced block")
            elif not decl["arrow"]:
                raise ValueError("unknown declaration extent")
            if re.search(r"\bclass\s", signature):
                owner, class_end = key, end
                result.blocks.append(_Block(key, i, i, True, signature.strip()))
            else:
                skip_until = end
                result.blocks.append(_Block(key, i, end, False, signature.split("=>")[0].strip()))
        elif match := re.match(r"^\s*(?:export\s+)?(import|(?:const|let|var)\s+([\w$]+))", line):
            result.blocks.append(_Block(f"{module}.{match[2] or 'import'}", i, i, True, is_import=match[1] == "import"))
    return result


def _structure(path: str, data: bytes) -> _Structure:
    if b"\0" in data:
        raise ValueError("binary file")
    text = data.decode("utf-8-sig")
    return _python(path, text) if path.endswith((".py", ".pyi")) else _text_structure(path, text)


_SIGNATURE = re.compile(
    r"签名|参数|返回类型|公共接口|重命名|删除函数|"
    r"\b(signatures?|parameters?|arguments?|return type|api(?!\.)|rename|remove|delete)\b", re.I,
)
_CROSS_FILE = re.compile(r"跨文件|所有调用|全部调用|全仓|整个项目|\b(all callers|across files|repo-wide)\b", re.I)
_IDENTIFIER = re.compile(r"[A-Za-z_$][\w$]*(?:\.[A-Za-z_$][\w$]*)*", re.ASCII)
_PATH = re.compile(r"[\w@+./-]+\.[A-Za-z0-9]+", re.ASCII)


def _estimate(
    root: Path, files: list[str], prompt: str, hint: str, truncated: bool,
) -> tuple[list[Scope], str]:
    prompt = prompt.replace("\\", "/")
    hint = hint.replace("\\", "/").strip("/")
    paths = set(files)
    selected: set[str] = set()
    intent = prompt
    if _CROSS_FILE.search(prompt):
        return [_scope("whole_repo")], "unbounded cross-file change"
    for match in _PATH.finditer(prompt):
        token = match[0].removeprefix("./")
        local = f"{hint}/{token}"
        if local in paths:
            selected.add(local)
        elif token in paths:
            selected.add(token)
        elif "/" not in token:
            matches = {p for p in paths if p.endswith("/" + token)}
            if len(matches) > 1:
                return [_scope("whole_repo")], "ambiguous path"
            if not matches:
                if PurePosixPath(token).suffix in _JS | {".py", ".pyi", ".md", ".txt"}:
                    return [_scope("whole_repo")], "unknown path"
                continue
            selected.update(matches)
        else:
            return [_scope("whole_repo")], "unknown path"
        intent = intent.replace(match[0], " ")

    def unknown(reason: str) -> tuple[list[Scope], str]:
        if len(selected) == 1 and not signature:
            return [_scope("whole_file", next(iter(selected)))], reason
        return [_scope("whole_repo")], reason

    signature = bool(_SIGNATURE.search(intent))
    words = set(_IDENTIFIER.findall(intent))
    import_request = bool(re.search(r"导入|\bimports?\b", intent, re.I))
    if import_request and not selected:
        return unknown("unspecified import target")
    candidates = selected or {p for p in paths if not hint or p.startswith(hint + "/")}
    hits: dict[str, list[tuple[str, _Structure, _Block]]] = {}
    for path in sorted(candidates):
        try:
            info = _structure(path, _local(root, path).read_bytes())
        except (SyntaxError, ValueError, RecursionError):
            if selected:
                return unknown("unparsed target")
            continue
        for block in info.blocks:
            name = block.key.rpartition(".")[2]
            if block.is_import and not selected and not import_request:
                continue
            matching = [word for word in words if block.key == word or block.key.endswith("." + word)]
            if not matching and not _IDENTIFIER.fullmatch(name) and name and name in intent:
                matching.append(name)
            if block.is_import and import_request:
                hits.setdefault(f"{path}:{block.start}", []).append((path, info, block))
            elif matching:
                hits.setdefault(max(matching, key=len), []).append((path, info, block))
    if not hits or any(len({(p, b.start, b.end) for p, _, b in group}) != 1 for group in hits.values()):
        return unknown("unknown or ambiguous symbol")
    if selected and selected != {p for group in hits.values() for p, _, _ in group}:
        return unknown("unresolved target")
    scopes: list[Scope] = []
    for group in hits.values():
        path, info, block = group[0]
        scopes.append(block.scope(path))
        if signature:
            if truncated or not block.signature:
                return [_scope("whole_repo")], "truncated signature search" if truncated else "unknown signature"
            scopes.append(_scope("public_sig_write", path, block.key))
        scopes.extend(info.dependencies(path, block.start, block.end))
    return scopes, ""


def prescan_workspace_prompt(
    project_root: str | Path, prompt: str, subdir_hint: str = "", *, vcs: str | None = None,
) -> PrescanResult:
    """Use a resolved workspace root, never a worker's filtered discovery list."""
    root = Path(project_root)
    try:
        files, base, dirty = _inventory(root, vcs)
        probe = sorted(files)[:MAX_PRESCAN_FILES + 1]
        truncated = len(probe) > MAX_PRESCAN_FILES
        scopes, reason = _estimate(root, probe[:MAX_PRESCAN_FILES], prompt, subdir_hint, truncated)
        if not base:
            reason = "no isolatable baseline" + (f": {reason}" if reason else "")
        return PrescanResult(scopes, base, dirty, truncated, reason)
    except _IO_ERRORS as exc:
        return PrescanResult([_scope("whole_repo")], "", True, False, f"enumeration failed: {exc}")


@dataclass(frozen=True)
class _Change:
    path: str
    old: bytes | None
    new: bytes | None


def _git_changes(root: Path, base: str) -> Iterator[_Change]:
    if not _GIT_OID.fullmatch(base):
        raise ValueError("missing or invalid Git baseline OID")
    _git_head(root)
    # Disabling rename detection deliberately gives both old and new paths.
    raw = _git(root, "diff", "--raw", "--no-abbrev", "--no-renames", "--no-ext-diff",
               "--ignore-submodules=none", "-z", f"{base}^{{commit}}", "--")
    entries = raw.decode().split("\0")
    for record, path in zip(entries[:-1:2], entries[1::2], strict=True):
        old_mode, new_mode, oid, _, status = record.split()
        if status not in {"A", "M", "D", "T"} or "160000" in {old_mode[1:], new_mode}:
            raise ValueError(f"unsupported Git diff entry {record}")
        old = None if status == "A" else _git(root, "cat-file", "blob", oid)
        new = None if status == "D" else _local(root, path).read_bytes()
        yield _Change(path, old, new)
    for path in _git(root, "ls-files", "-z", "--others", "--exclude-standard").decode().split("\0"):
        if path:
            yield _Change(path, None, _local(root, path).read_bytes())


def _p4_changes(root: Path, base: str) -> Iterator[_Change]:
    """Read a controlled snapshot. Each files entry has relpath, sha256 and a retained baseline copy."""
    raw = _local(root, _MANIFEST).read_bytes()
    manifest = json.loads(raw)
    if not isinstance(manifest, dict):
        raise ValueError("invalid P4 manifest")
    files = manifest.get("files")
    if isinstance(files, dict):
        files = [dict(entry, relpath=path) if isinstance(entry, dict) else None for path, entry in files.items()]
    if not isinstance(files, list):
        raise ValueError("missing P4 file list")
    copies = manifest.get("baseline_dir", ".baseline")
    if not isinstance(copies, str):
        raise ValueError("invalid P4 copy directory")
    _local(root, copies)
    originals: dict[str, tuple[str, str]] = {}
    metadata = {_MANIFEST}
    seen: set[str] = set()
    have = []
    for entry in files:
        if not isinstance(entry, dict):
            raise ValueError("invalid P4 entry")
        path = entry.get("relpath")
        if not isinstance(path, str) or path in seen or path == _MANIFEST or path.startswith(copies + "/"):
            raise ValueError("invalid or duplicate P4 path")
        seen.add(path)
        _local(root, path)
        if entry.get("exists") is False:
            continue
        copy = entry.get("base_copy", f"{copies}/{path}")
        digest = entry.get("sha256")
        if not isinstance(copy, str) or not isinstance(digest, str) or copy in metadata or copy == path:
            raise ValueError("invalid P4 baseline reference")
        originals[path] = (copy, digest)
        metadata.add(copy)
        have.append((path, str(entry.get("depot_path", "")), str(entry.get("have_rev", ""))))
    if metadata.intersection(seen):
        raise ValueError("P4 metadata overlaps source files")
    if base and base not in {_have_digest(have), hashlib.sha256(raw).hexdigest()}:
        raise ValueError("P4 baseline fingerprint mismatch")
    live = set(_walk(root)) - metadata
    if any(p.startswith(copies + "/") for p in live):
        raise ValueError("unlisted P4 baseline copy")
    for path in sorted(live | originals.keys()):
        old = None
        if path in originals:
            copy, digest = originals[path]
            old = _local(root, copy).read_bytes()
            if hashlib.sha256(old).hexdigest() != digest:
                raise ValueError(f"corrupt baseline copy for {path}")
        new = _local(root, path).read_bytes() if path in live else None
        if old != new:
            yield _Change(path, old, new)


def _changed_scopes(change: _Change, *, git: bool) -> Iterator[Scope]:
    path = change.path
    old, new = change.old or b"", change.new or b""
    try:
        before, after = _structure(path, old), _structure(path, new)
    except (ValueError, SyntaxError, RecursionError):
        yield _scope("whole_file", path)
        if path.endswith((".py", ".pyi")) or PurePosixPath(path).suffix in _JS:
            if b"\0" not in old + new:
                yield _scope("whole_repo")
        return

    def lines(data: bytes) -> list[bytes]:
        return (data.replace(b"\r\n", b"\n") if git else data).splitlines(keepends=True)

    left, right = lines(old), lines(new)
    if change.old is None or change.new is None or left == right:
        # File identity and mode changes have no narrower safe extent.
        yield _scope("whole_file", path)
    signatures = [{(b.key, b.signature) for b in info.blocks if b.signature} for info in (before, after)]
    for key in sorted({key for key, _ in signatures[0] ^ signatures[1]}):
        yield _scope("public_sig_write", path, key)

    reads: set[str] = set()
    for op, a, b, c, d in difflib.SequenceMatcher(None, left, right, autojunk=False).get_opcodes():
        if op == "equal":
            continue
        start, end = (a + 1, b) if a < b else (max(1, a), max(1, a))
        overlaps = []
        for info, low, high in ((before, a, b), (after, c, d)):
            if low == high:
                continue
            touched = [block for block in info.blocks if block.start <= high and block.end > low]
            overlaps.extend(touched)
            for line, keys in info.reads.items():
                if low < line <= high or any(block.start <= line <= block.end for block in touched):
                    reads.update(keys)
        headers = [block for block in before.blocks if block.header and block.start <= b and block.end > a]
        # Preserve separate old header intervals even when adjacent edits form one hunk.
        cursor = start
        for block in sorted(headers, key=lambda target: target.start):
            if cursor < block.start:
                yield _scope("symbol_span", path, "", cursor, block.start - 1)
            yield _scope("module_header_span", path, block.key, max(start, block.start), min(end, block.end))
            cursor = max(cursor, block.end + 1)
        if cursor <= end:
            added_header = not headers and any(block.header for block in overlaps)
            keys = {block.key for block in overlaps if block.header == added_header}
            key = next(iter(keys)) if len(keys) == 1 else ""
            yield _scope("module_header_span" if added_header else "symbol_span", path, key, cursor, end)
    for key in sorted(reads):
        yield _scope("public_sig_read", path, key)


def measure_isolation_scopes(
    isolation_path: str | Path, base_fingerprint: str = "", *, vcs: str | None = None,
) -> Measurement:
    """Never publish a partial walk, or infer an empty change from an unreadable baseline."""
    root = Path(isolation_path)
    try:
        backend = vcs or ("git" if (root / ".git").exists() else "p4")
        if backend not in {"git", "p4"}:
            raise ValueError("unknown isolation backend")
        changes = _git_changes(root, base_fingerprint) if backend == "git" else _p4_changes(root, base_fingerprint)
        scopes = [
            {**scope, "source": "measured"}
            for change in changes for scope in _changed_scopes(change, git=backend == "git")
        ]
        return Measurement(scopes, empty_diff=not scopes)
    except _IO_ERRORS as exc:
        raise MeasurementError(f"cannot measure isolation: {exc}") from exc
