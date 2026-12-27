"""Post-run scope enforcement: archive & auto-revert out-of-scope / protected-path edits BEFORE verification.

Git worktrees are enforced against git's own NUL-delimited, rename-free view of the work tree, so a revert
is complete even when the observation lists C-quoted paths (non-ASCII / spaces) or rename notation
(`src/{a.py => b.py}`), when the worker staged brand-new files (`git add`; a single such path used to abort
the whole batched `git checkout`, leaving e.g. a tampered `uv.lock` in place), or when it edited
`.gitignore` to hide a file (paths revealed by a revert pass are re-judged until the tree is stable).
Every revert is re-verified: `reverted_files` lists only paths that really are back to base, anything else
lands in `revert_failures`.

Protected paths without a `/` match at any depth (`package-lock.json` also protects
`frontend/package-lock.json`), and only an exact write_scope entry (or `allow_dependency_changes`) authorizes
touching one — a directory / glob scope such as `frontend/` or `*` does not.

Never acted upon: untracked files inside hydration-managed dirs (`.venv/`, `node_modules/`,
`.oh-bros-cargo-target/`) — environment, not candidate; `node_modules` may even be a read-only junction into
the main repo — and anything reachable only through a symlink/junction.

Evidence is byte-exact: `reverted_out_of_scope.patch` is raw `git diff --binary` output (never decoded /
newline-translated, so CRLF files, non-UTF-8 bytes and base85 hunks survive and `git apply` re-applies it on
Windows too), preceded by a `#` preamble listing backed-up untracked files / links (ignored by `git apply`).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from oh_bros.workspace.hydrate import prune_empty_parents, remove_entry, resolve_inside
from oh_bros.workspace.isolation import (
    PreparedWorkspace,
    WorkspaceObservation,
    _run_git,
    _same_or_contains_root,
    is_portal_path,
    is_reparse_or_symlink,
    portal_violations,
)
from oh_bros.workspace.scope_lock import path_matches_any

_IS_WINDOWS = os.name == "nt"
_ENV_MANAGED_DIRS = frozenset({".venv", "node_modules", ".oh-bros-cargo-target"})
_MAX_PASSES = 4
_CHUNK = 64
_C_ESCAPES = {"a": 7, "b": 8, "t": 9, "n": 10, "v": 11, "f": 12, "r": 13, '"': 34, "\\": 92}
_BRACE_RENAME_RE = re.compile(r"^(?P<pre>[^{}]*)\{(?P<old>[^{}]*) => (?P<new>[^{}]*)\}(?P<post>[^{}]*)$")


@dataclass
class ScopeRevertResult:
    reverted_files: list[str] = field(default_factory=list)
    reverted_patch_ref: str | None = None
    protected_violations: list[str] = field(default_factory=list)
    revert_failures: list[str] = field(default_factory=list)
    evidence_capture_error: str | None = None


# ── Path normalization ──────────────────────────────────────────────────────


def _unquote_git_path(raw: str) -> str:
    """Decode git's C-style quoting (`"docs/\\350\\257\\264.md"`) back to the real UTF-8 path."""
    s = raw.strip()
    if len(s) < 2 or s[0] != '"' or s[-1] != '"':
        return s
    body = s[1:-1]
    buf = bytearray()
    i = 0
    while i < len(body):
        ch = body[i]
        if ch == "\\" and i + 1 < len(body):
            octal = body[i + 1 : i + 4]
            if len(octal) == 3 and all(c in "01234567" for c in octal):
                buf.append(int(octal, 8) & 0xFF)
                i += 4
                continue
            nxt = body[i + 1]
            if nxt in _C_ESCAPES:
                buf.append(_C_ESCAPES[nxt])
            else:
                buf.extend(nxt.encode("utf-8"))
            i += 2
            continue
        buf.extend(ch.encode("utf-8"))
        i += 1
    return buf.decode("utf-8", errors="replace")


def _expand_observed(raw: str, *, allow_rename: bool) -> list[str]:
    """Observation entry -> real repo-relative paths (rename notation yields both sides)."""
    s = _unquote_git_path(raw).replace("\\", "/").lstrip("/")
    if allow_rename:
        m = _BRACE_RENAME_RE.match(s)
        if m:
            old = re.sub(r"/{2,}", "/", m["pre"] + m["old"] + m["post"]).strip("/")
            new = re.sub(r"/{2,}", "/", m["pre"] + m["new"] + m["post"]).strip("/")
            return [p for p in (old, new) if p]
        if " => " in s:
            old, new = s.split(" => ", 1)
            return [p for p in (old.strip(), new.strip()) if p]
    return [s] if s else []


def _fold(s: str) -> str:
    return s.lower() if _IS_WINDOWS else s


def _clean_pattern(pat: str) -> str:
    p = pat.replace("\\", "/").strip()
    while p.startswith("./"):
        p = p[2:]
    return p.lstrip("/")


def _matches_any(rel_path: str, patterns: list[str]) -> bool:
    return path_matches_any(rel_path, patterns, basename_fallback=False)


def _matches_protected(rel: str, patterns: list[str]) -> bool:
    cleaned = [p for pat in patterns if (p := _clean_pattern(pat))]
    return path_matches_any(rel, cleaned, basename_fallback=True)


def _explicitly_allowed(rel: str, write_scope: list[str]) -> bool:
    """Only a literal write_scope entry naming exactly this path authorizes a protected-path edit."""
    target = _fold(rel.replace("\\", "/").lstrip("/"))
    return any(_fold(_clean_pattern(entry).rstrip("/")) == target for entry in write_scope or [])


def _is_env_managed(rel: str) -> bool:
    return any(part in _ENV_MANAGED_DIRS for part in rel.replace("\\", "/").split("/"))


@dataclass
class _Policy:
    read_only: bool
    write_scope: list[str]
    protected_paths: list[str]
    allow_dependency_changes: bool

    def judge(self, rel: str, *, tracked: bool) -> tuple[bool, bool]:
        """`(must_revert, is_protected_violation)`."""
        if is_portal_path(rel) or (not tracked and _is_env_managed(rel)):
            return False, False
        protected = (
            not self.read_only
            and not self.allow_dependency_changes
            and bool(self.protected_paths)
            and _matches_protected(rel, self.protected_paths)
            and not _explicitly_allowed(rel, self.write_scope)
        )
        out_of_scope = self.read_only or (bool(self.write_scope) and not _matches_any(rel, self.write_scope))
        return out_of_scope or protected, protected


def _chunks(items: list[str]) -> list[list[str]]:
    return [items[i : i + _CHUNK] for i in range(0, len(items), _CHUNK)]


# Pinned so user/global git config (color.ui=always, diff.noprefix, external diff / textconv drivers) can
# never turn the evidence into something `git apply` rejects.
_EVIDENCE_DIFF = [
    "--literal-pathspecs", "diff", "--binary", "--no-renames", "--no-color", "--no-ext-diff", "--no-textconv",
    "--src-prefix=a/", "--dst-prefix=b/",
]


def _git_diff_bytes(work_dir: Path, base: str, paths: list[str], *, cached: bool = False) -> bytes:
    args = ["git", *_EVIDENCE_DIFF, *(["--cached"] if cached else []), *([base] if base else []), "--", *paths]
    result = subprocess.run(
        args, cwd=work_dir, capture_output=True, timeout=120, check=True,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0) if _IS_WINDOWS else 0,
    )
    result.check_returncode()
    if not result.stdout:
        quiet = _run_git(work_dir, [*args[1:args.index("--")], "--quiet", "--", *paths])
        if quiet.returncode:
            raise ValueError(f"Unexpected empty Git diff for {paths!r} (status {quiet.returncode})")
    return result.stdout


def _sync_directory(directory: Path) -> None:
    if os.name != "nt":
        fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _atomic_evidence(path: Path, data: bytes) -> dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        _sync_directory(path.parent)
    finally:
        Path(name).unlink(missing_ok=True)
    ref = {"artifact": path.name, "size": len(data), "sha256": hashlib.sha256(data).hexdigest()}
    _verified_bytes(path.parent, ref)
    return ref


def _verified_bytes(root: Path, ref: dict[str, Any]) -> bytes:
    name = ref["artifact"]
    if Path(name).name != name or is_reparse_or_symlink(root / name):
        raise ValueError("Invalid scope evidence artifact path")
    data = (root / name).read_bytes()
    if len(data) != ref["size"] or hashlib.sha256(data).hexdigest() != ref["sha256"]:
        raise ValueError(f"Scope evidence integrity check failed for {name}")
    return data


def _entry_state(work: Path, rel: str) -> tuple[str, bytes]:
    entry = resolve_inside(work, rel)
    if entry is None or entry != work / rel or Path(rel).is_absolute() or ".." in Path(rel).parts:
        raise ValueError(f"Unsafe scope path {rel!r}")
    if is_reparse_or_symlink(entry):
        return "link", os.fsencode(os.readlink(entry))
    if not os.path.lexists(entry):
        return "missing", b""
    if not entry.is_file():
        raise ValueError(f"Cannot capture non-file {rel!r}")
    return f"file:{entry.stat().st_mode:o}", entry.read_bytes()


def _signature(work: Path, rel: str, *, git: bool) -> tuple[dict[str, str], bytes]:
    kind, data = _entry_state(work, rel)
    state = {"kind": kind, "sha256": hashlib.sha256(data).hexdigest()}
    if git:
        index = _run_git(work, ["--literal-pathspecs", "ls-files", "--stage", "-z", "--", rel])
        index.check_returncode()
        state["index"] = index.stdout
    return state, data


def _capture_round(
    work: Path, attempt: Path, paths: list[str], tracked: set[str], base: str | None, restore: set[str],
    res: ScopeRevertResult,
) -> dict[str, dict[str, str]]:
    """Publish all artifacts before returning any authority to revert a path."""
    if _same_or_contains_root(work, attempt) or is_reparse_or_symlink(attempt):
        raise ValueError("Scope evidence must be outside the worker directory")
    rounds = attempt / "reverted_rounds"
    if is_reparse_or_symlink(rounds):
        raise ValueError("Unsafe scope evidence directory")
    rounds.mkdir(parents=True, exist_ok=True)
    attested: dict[str, dict[str, str]] = {}
    notes: list[bytes] = []
    patches: list[bytes] = []
    # A retry must respect the state attested before the crash, even if the worker changed it subsequently.
    for manifest in sorted(rounds.glob("*/manifest.json")):
        if is_reparse_or_symlink(manifest.parent) or is_reparse_or_symlink(manifest):
            raise ValueError("Unsafe scope manifest")
        history = json.loads(manifest.read_bytes())
        if history["base"] != base or history["work_dir"] != str(work):
            raise ValueError("Scope evidence belongs to a different workspace")
        for entry in history["entries"]:
            attested[entry["path"]] = entry["state"]
            for key, ref in entry["artifacts"].items():
                data = _verified_bytes(manifest.parent, ref)
                if key == "patch":
                    patches.append(data)
            notes.append(entry["note"].encode())
    new = [rel for rel in paths if rel not in attested]
    if new:
        round_dir = Path(tempfile.mkdtemp(prefix=f"round-{time.time_ns()}-", dir=rounds))
        entries = []
        for number, rel in enumerate(new):
            state, content = _signature(work, rel, git=base is not None)
            artifacts = {}
            note = ""
            indexed = rel in tracked or bool(state.get("index")) or rel in restore
            if base and indexed:
                staged = _git_diff_bytes(work, base, [rel], cached=True)
                unstaged = _git_diff_bytes(work, "", [rel])
                if not staged and not unstaged:
                    raise ValueError(f"Unexpected empty Git diff for {rel!r}")
                for label, patch in (("staged", staged), ("unstaged", unstaged),
                                     ("patch", _git_diff_bytes(work, base, [rel]))):
                    artifacts[label] = _atomic_evidence(round_dir / f"{number}.{label}.patch", patch)
                    if label == "patch":
                        patches.append(patch)
            # Git filters and a staged deletion followed by an untracked recreation can
            # hide literal worktree bytes from both diffs. Keep a byte-exact recovery copy.
            if state["kind"] != "missing":
                artifacts["backup"] = _atomic_evidence(round_dir / f"{number}.backup", content)
            if rel not in restore or base is None:
                category = "reverted_snapshot" if rel in restore else "reverted_untracked"
                shown = _note_path(rel)
                if state["kind"] != "missing":
                    dest = resolve_inside(attempt, f"{category}/{rel}")
                    if dest is None or is_reparse_or_symlink(dest):
                        raise ValueError(f"Unsafe scope backup path for {rel!r}")
                    _atomic_evidence(dest, content)
                    label = "SNAPSHOT FILE" if rel in restore else "UNTRACKED FILE"
                    note = f"# REVERTED {label}: {shown} (backed up to {category}/{shown})\n"
                else:
                    note = f"# REVERTED DELETION: {shown}\n"
            notes.append(note.encode())
            attested[rel] = state
            entries.append({"path": rel, "status": "tracked" if indexed else "untracked", "state": state,
                            "artifacts": artifacts, "note": note})
        manifest_data = json.dumps({"base": base, "work_dir": str(work), "entries": entries}).encode()
        _atomic_evidence(round_dir / "manifest.json", manifest_data)
        _sync_directory(rounds)
    patch_file = attempt / "reverted_out_of_scope.patch"
    _atomic_evidence(patch_file, b"".join(notes) + b"\n" + b"".join(patches))
    res.reverted_patch_ref = str(patch_file)
    for rel in paths:
        if _signature(work, rel, git=base is not None)[0] != attested[rel]:
            raise ValueError(f"Scope path changed since evidence capture: {rel!r}")
    return attested


def _note_path(rel: str) -> str:
    """A worker-chosen file name must never inject lines (e.g. a fake `diff --git` header) into the preamble."""
    return rel if rel.isprintable() else repr(rel)


def _git_view(work_dir: Path, base: str) -> tuple[set[str], set[str]] | None:
    """`(changed-vs-base paths incl. staged-new, untracked paths)` — NUL-safe, no renames, EOL-insensitive."""
    diff = _run_git(work_dir, ["diff", "--name-only", "--no-renames", "--ignore-cr-at-eol", "-z", base, "--"])
    status = _run_git(work_dir, ["status", "--porcelain=v1", "-z", "-uall", "--no-renames"])
    staged = _run_git(work_dir, ["diff", "--cached", "--name-only", "--no-renames", "-z", base, "--"])
    if diff.returncode or staged.returncode or status.returncode:
        return None
    tracked = {p for output in (diff.stdout, staged.stdout) for p in (output or "").split("\0") if p}
    untracked = {item[3:] for item in (status.stdout or "").split("\0") if item.startswith("?? ")}
    return tracked, untracked


def _exists_in_base(work_dir: Path, base: str, paths: list[str]) -> set[str]:
    found: set[str] = set()
    for chunk in _chunks(sorted(paths)):
        res = _run_git(work_dir, ["--literal-pathspecs", "ls-tree", "-r", "-z", "--name-only", base, "--", *chunk])
        res.check_returncode()
        found.update(p for p in (res.stdout or "").split("\0") if p)
    return found & set(paths)


def _enforce_git(ws: PreparedWorkspace, obs: WorkspaceObservation, *, attempt_dir: Path, policy: _Policy) -> ScopeRevertResult:
    res = ScopeRevertResult()
    work_dir, base = ws.work_dir, str(ws.base_commit)
    obs_tracked = {p for raw in obs.diff_files for p in _expand_observed(raw, allow_rename=True)}
    obs_untracked = {p for raw in obs.untracked_files for p in _expand_observed(raw, allow_rename=False)}
    view = _git_view(work_dir, base)
    seen_visible: set[str] = (view[0] | view[1]) if view else (obs_tracked | obs_untracked)

    protected: set[str] = set()

    def judge_all(paths: set[str], tracked: set[str]) -> list[str]:
        out: list[str] = []
        for rel in sorted(paths):
            must, prot = policy.judge(rel, tracked=rel in tracked)
            if prot:
                protected.add(rel)
            if must:
                out.append(rel)
        return out

    # Pass 1 judges the caller's observation (which may deliberately exclude e.g. copied env files);
    # later passes judge only paths that the revert itself made visible.
    if view is not None:
        obs_tracked = view[0]
        obs_untracked &= view[1]
    candidates = judge_all(obs_tracked | obs_untracked, obs_tracked)
    if not candidates:
        # Nothing will be reverted, so no revert can reveal a new path: the second/final `_git_view` would
        # only re-spawn two Git processes on every clean task.
        res.protected_violations = sorted(protected)
        return res
    attempted: set[str] = set()
    failures: set[str] = set()
    for _ in range(_MAX_PASSES):
        todo = [p for p in candidates if p not in attempted]
        if not todo:
            break
        attempted.update(todo)
        try:
            if view is None:
                raise ValueError("Cannot inspect Git working tree")
            restore = _exists_in_base(work_dir, base, todo)
            states = _capture_round(work_dir, attempt_dir, todo, view[0], base, restore, res)
            for rel in todo:
                if _signature(work_dir, rel, git=True)[0] != states[rel]:
                    raise ValueError(f"Scope path changed before revert: {rel!r}")
                if rel in restore:
                    _run_git(work_dir, ["--literal-pathspecs", "checkout", base, "--", rel]).check_returncode()
                else:
                    _run_git(work_dir, ["--literal-pathspecs", "rm", "--cached", "-f", "-q", "--ignore-unmatch", "--", rel]).check_returncode()
                    target = resolve_inside(work_dir, rel)
                    if target is not None and os.path.lexists(target):
                        if _signature(work_dir, rel, git=False)[0]["sha256"] != states[rel]["sha256"]:
                            raise ValueError(f"Scope path changed before removal: {rel!r}")
                        remove_entry(target)
                        prune_empty_parents(target, work_dir)
        except (OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
            res.evidence_capture_error = str(exc)
            failures.update(todo)
            break

        # 3. Re-read the tree: anything newly visible (e.g. a `.gitignore` revert un-hid a file) is re-judged
        view = _git_view(work_dir, base)
        if view is None:
            break
        now_visible = view[0] | view[1]
        revealed = now_visible - seen_visible - attempted
        seen_visible |= now_visible
        candidates = judge_all(revealed, view[0])

    final = _git_view(work_dir, base)
    still_changed = (final[0] | final[1]) if final else set(attempted)
    failures.update(p for p in attempted if p in still_changed)
    res.revert_failures = sorted(failures)
    res.reverted_files = sorted(attempted - failures)
    res.protected_violations = sorted(protected)
    return res


# ── Non-Git snapshot enforcement ────────────────────────────────────────────


def _sha256_file(p: Path) -> str | None:
    try:
        return hashlib.sha256(p.read_bytes()).hexdigest()
    except OSError:
        return None


def _enforce_snapshot(
    ws: PreparedWorkspace,
    obs: WorkspaceObservation,
    *,
    attempt_dir: Path,
    policy: _Policy,
    baseline_snapshot_dir: Path | None,
) -> ScopeRevertResult:
    res = ScopeRevertResult()
    tracked = {p.replace("\\", "/").lstrip("/") for p in obs.diff_files}
    untracked = {p.replace("\\", "/").lstrip("/") for p in obs.untracked_files}
    candidates: list[str] = []
    protected: set[str] = set()
    for rel in sorted(tracked | untracked):
        must, prot = policy.judge(rel, tracked=rel in tracked)
        if prot:
            protected.add(rel)
        if must:
            candidates.append(rel)
    res.protected_violations = sorted(protected)
    if not candidates:
        return res

    if _same_or_contains_root(ws.work_dir, ws.project_root):
        # Defensive guard: never delete or overwrite files directly inside the live project_root.
        res.revert_failures = sorted(candidates)
        return res

    restore_root = (
        baseline_snapshot_dir if (baseline_snapshot_dir and baseline_snapshot_dir.exists()) else ws.project_root
    )
    failures: set[str] = set()
    try:
        states = _capture_round(ws.work_dir, attempt_dir, candidates, tracked, None, tracked, res)
    except (OSError, ValueError, KeyError) as exc:
        res.evidence_capture_error = str(exc)
        res.revert_failures = candidates
        return res

    for rel in candidates:
        dst = resolve_inside(ws.work_dir, rel)
        if dst is None:
            failures.add(rel)
            continue
        try:
            if _signature(ws.work_dir, rel, git=False)[0] != states[rel]:
                raise OSError(f"Scope path changed before revert: {rel!r}")
            if rel in tracked:
                orig = resolve_inside(restore_root, rel)
                if orig is not None and orig.is_file() and not is_reparse_or_symlink(orig):
                    if os.path.lexists(dst) and (dst.is_dir() or is_reparse_or_symlink(dst)):
                        remove_entry(dst)
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(orig, dst)
                elif os.path.lexists(dst):
                    remove_entry(dst)
                    prune_empty_parents(dst, ws.work_dir)
            else:
                if os.path.lexists(dst):
                    remove_entry(dst)
                    prune_empty_parents(dst, ws.work_dir)
        except OSError:
            failures.add(rel)
            continue

        # Verify against the pre-dispatch hashes of THIS workspace (restore_root may be older / newer)
        if ws.baseline_hashes:
            expected = ws.baseline_hashes.get(rel)
            if expected is not None:
                if _sha256_file(dst) != expected:
                    failures.add(rel)
            elif os.path.lexists(dst):
                failures.add(rel)

    res.revert_failures = sorted(failures)
    res.reverted_files = sorted(set(candidates) - failures)
    return res


def enforce_and_revert_out_of_scope(
    ws: PreparedWorkspace,
    obs: WorkspaceObservation,
    *,
    attempt_dir: Path,
    read_only: bool,
    write_scope: list[str],
    protected_paths: list[str],
    allow_dependency_changes: bool,
    baseline_snapshot_dir: Path | None = None,
) -> ScopeRevertResult:
    """Detect protected/out-of-scope modifications, archive full patch/files, and revert them cleanly."""
    policy = _Policy(
        read_only=read_only,
        write_scope=list(write_scope or []),
        # Project configs may spell repo-relative protection rules with a leading slash.
        protected_paths=[p for entry in protected_paths or [] if (p := _clean_pattern(entry))],
        allow_dependency_changes=allow_dependency_changes,
    )
    if ws.mode == "direct":
        # Direct read-only workspaces point at the live project_root: judge scope purely in memory
        # (ZERO disk I/O) and fail closed — never delete or overwrite files in place.
        res = ScopeRevertResult()
        tracked = {p.replace("\\", "/").lstrip("/") for p in obs.diff_files}
        # Normalize BEFORE deduplicating so `a\b.py` and `a/b.py` cannot yield duplicate revert entries.
        all_paths = sorted(tracked | {p.replace("\\", "/").lstrip("/") for p in obs.untracked_files})
        if not all_paths:
            return res
        protected: set[str] = set()
        candidates: list[str] = []
        for rel in all_paths:
            must, prot = policy.judge(rel, tracked=rel in tracked)
            if prot:
                protected.add(rel)
            if must:
                candidates.append(rel)
        res.protected_violations = sorted(protected)
        res.revert_failures = sorted(candidates)
        return res
    if violations := portal_violations(ws.work_dir):
        obs.reparse_violations = sorted(set(obs.reparse_violations).union(violations))
    if ws.mode == "git_worktree" and ws.base_commit:
        return _enforce_git(ws, obs, attempt_dir=attempt_dir, policy=policy)
    return _enforce_snapshot(
        ws, obs, attempt_dir=attempt_dir, policy=policy, baseline_snapshot_dir=baseline_snapshot_dir
    )
