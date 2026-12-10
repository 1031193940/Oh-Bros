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
import os
import re
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

from oh_bros.workspace.hydrate import prune_empty_parents, remove_entry, resolve_inside
from oh_bros.workspace.isolation import (
    PreparedWorkspace,
    WorkspaceObservation,
    _run_git,
    _same_or_contains_root,
    is_reparse_or_symlink,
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
        if not tracked and _is_env_managed(rel):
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


def _git_diff_bytes(work_dir: Path, base: str, paths: list[str]) -> bytes:
    """Raw `git diff` bytes (`_run_git` decodes with universal newlines + U+FFFD: lossy for evidence)."""
    kwargs: dict[str, object] = {"cwd": str(work_dir), "capture_output": True, "timeout": 120}
    if _IS_WINDOWS:
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    try:
        res = subprocess.run(["git", *_EVIDENCE_DIFF, base, "--", *paths], **kwargs)  # type: ignore[call-overload]
    except (OSError, subprocess.SubprocessError):
        return b""
    return res.stdout or b""


def _write_patch(attempt_dir: Path, diffs: list[bytes], notes: list[str], res: ScopeRevertResult) -> None:
    """Write the evidence as BYTES (text mode would rewrite every `\\n` as CRLF on Windows and make the patch
    unappliable). Notes go first as a `#` preamble, which `git apply` skips before the first diff header."""
    if not diffs and not notes:
        return
    payload = b"".join(n.encode("utf-8") for n in notes)
    if notes and diffs:
        payload += b"\n"
    payload += b"".join(d if d.endswith(b"\n") else d + b"\n" for d in diffs)
    attempt_dir.mkdir(parents=True, exist_ok=True)
    patch_file = attempt_dir / "reverted_out_of_scope.patch"
    tmp = patch_file.with_name(patch_file.name + ".tmp")
    tmp.write_bytes(payload)
    os.replace(tmp, patch_file)
    res.reverted_patch_ref = str(patch_file)


def _note_path(rel: str) -> str:
    """A worker-chosen file name must never inject lines (e.g. a fake `diff --git` header) into the preamble."""
    return rel if rel.isprintable() else repr(rel)


def _backup_entry(work_dir: Path, rel: str, backup_dir: Path, *, label: str = "UNTRACKED FILE") -> str | None:
    src = resolve_inside(work_dir, rel)
    if src is None or not os.path.lexists(src):
        return None
    shown = _note_path(rel)
    if is_reparse_or_symlink(src):
        return f"# REVERTED LINK: {shown} -> {_note_path(os.path.realpath(src))}\n"
    if src.is_file():
        dst = resolve_inside(backup_dir, rel)
        if dst is not None:
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
            return f"# REVERTED {label}: {shown} (backed up to {backup_dir.name}/{shown})\n"
    return None


# ── Git worktree enforcement ────────────────────────────────────────────────


def _git_view(work_dir: Path, base: str) -> tuple[set[str], set[str]] | None:
    """`(changed-vs-base paths incl. staged-new, untracked paths)` — NUL-safe, no renames, EOL-insensitive."""
    diff = _run_git(work_dir, ["diff", "--name-only", "--no-renames", "--ignore-cr-at-eol", "-z", base, "--"])
    status = _run_git(work_dir, ["status", "--porcelain=v1", "-z", "-uall", "--no-renames"])
    if diff.returncode != 0 or status.returncode != 0:
        return None
    tracked = {p for p in (diff.stdout or "").split("\0") if p}
    untracked = {item[3:] for item in (status.stdout or "").split("\0") if item.startswith("?? ")}
    return tracked, untracked


def _exists_in_base(work_dir: Path, base: str, paths: list[str]) -> set[str]:
    found: set[str] = set()
    for chunk in _chunks(sorted(paths)):
        res = _run_git(work_dir, ["--literal-pathspecs", "ls-tree", "-r", "-z", "--name-only", base, "--", *chunk])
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
    candidates = judge_all(obs_tracked | obs_untracked, obs_tracked)
    if not candidates:
        # Nothing will be reverted, so no revert can reveal a new path: the second/final `_git_view` would
        # only re-spawn two Git processes on every clean task.
        res.protected_violations = sorted(protected)
        return res
    attempted: set[str] = set()
    failures: set[str] = set()
    diffs: list[bytes] = []
    notes: list[str] = []
    backup_dir = attempt_dir / "reverted_untracked"

    for _ in range(_MAX_PASSES):
        todo = [p for p in candidates if p not in attempted]
        if not todo:
            break
        attempted.update(todo)
        safe = [p for p in todo if resolve_inside(work_dir, p) is not None]
        failures.update(p for p in todo if p not in safe)  # reachable only through a link: never touch
        in_base = _exists_in_base(work_dir, base, safe)
        restore = sorted(p for p in safe if p in in_base)
        drop = sorted(p for p in safe if p not in in_base)

        # 1. Archive evidence BEFORE reverting anything (staged-new paths are part of `git diff <base>`)
        for chunk in _chunks(restore + [p for p in drop if p in obs_tracked]):
            diff_out = _git_diff_bytes(work_dir, base, chunk)
            if diff_out:
                diffs.append(diff_out)
        for rel in drop:
            note = _backup_entry(work_dir, rel, backup_dir)
            if note:
                notes.append(note)

        # 2. Revert: restore base content, or drop paths that do not exist in base (index + work tree)
        for chunk in _chunks(restore):
            if _run_git(work_dir, ["--literal-pathspecs", "checkout", base, "--", *chunk]).returncode != 0:
                for rel in chunk:  # salvage the rest of the batch
                    _run_git(work_dir, ["--literal-pathspecs", "checkout", base, "--", rel])
        for chunk in _chunks(drop):
            _run_git(work_dir, ["--literal-pathspecs", "rm", "--cached", "-q", "--ignore-unmatch", "--", *chunk])
        for rel in drop:
            target = resolve_inside(work_dir, rel)
            if target is not None and os.path.lexists(target):
                try:
                    remove_entry(target)
                    prune_empty_parents(target, work_dir)
                except OSError:
                    failures.add(rel)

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
    _write_patch(attempt_dir, diffs, notes, res)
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
    notes: list[str] = []
    backup_dir = attempt_dir / "reverted_untracked"
    snapshot_backup_dir = attempt_dir / "reverted_snapshot"
    failures: set[str] = set()

    for rel in candidates:
        dst = resolve_inside(ws.work_dir, rel)
        if dst is None:
            failures.add(rel)
            continue
        try:
            if rel in tracked:
                # Byte-exact copy of the worker's version (a decoded inline body was lossy for binary / CRLF)
                note = _backup_entry(ws.work_dir, rel, snapshot_backup_dir, label="SNAPSHOT FILE")
                notes.append(note or f"# REVERTED SNAPSHOT FILE: {_note_path(rel)} (deleted by worker)\n")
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
                note = _backup_entry(ws.work_dir, rel, backup_dir)
                if note:
                    notes.append(note)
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
    _write_patch(attempt_dir, [], notes, res)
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
    if ws.mode == "git_worktree" and ws.base_commit:
        return _enforce_git(ws, obs, attempt_dir=attempt_dir, policy=policy)
    return _enforce_snapshot(
        ws, obs, attempt_dir=attempt_dir, policy=policy, baseline_snapshot_dir=baseline_snapshot_dir
    )
