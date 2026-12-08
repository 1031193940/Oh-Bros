"""Code-level blind review pack builder that strips author identity, family, and self-reported summary."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path

from oh_bros.contracts import AccessMode, TaskBrief
from oh_bros.discovery.engine import resolve_host_native_family
from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger, validate_run_id
from oh_bros.workspace.isolation import (
    _run_git,
    detect_git_repo,
    is_reparse_or_symlink,
    is_secret_filename,
    snapshot_directory_hashes,
)

from oh_bros.workspace.scope_lock import path_matches_any

# Legacy default for callers without native host information.
WORKSPACE_DIFF_IMPLICIT_FAMILY = "google"
BLIND_REVIEW_MAX_DIFF_CHARS = 64_000
_MAX_UNTRACKED_FILE_BYTES = BLIND_REVIEW_MAX_DIFF_CHARS
_MAX_DIFF_CHARS = BLIND_REVIEW_MAX_DIFF_CHARS
_DIFF_BATCH_MAX_PATHS = 150
_DIFF_BATCH_MAX_CHARS = 12_000
_SKIP_DIRS = {".git", ".venv", "node_modules", "__pycache__", ".oh-bros-cargo-target"}
_TARGET_SAFE_RE = re.compile(r"[^A-Za-z0-9._-]")

# Deterministic risk priority for diff sections (applied BEFORE `_MAX_DIFF_CHARS` truncation so the
# highest-risk files always survive the budget): 0 high-risk gates/governance, 1 core source,
# 2 tests, 3 docs/assets/remaining.
_DIFF_P0_NAMES = frozenset({"contracts.py", ".oh-bros.yaml", "pyproject.toml"})
_DIFF_P0_LOCKFILES = frozenset({
    "uv.lock", "package-lock.json", "cargo.lock", "go.sum", "poetry.lock", "yarn.lock", "pnpm-lock.yaml",
})
_DIFF_P0_STEMS = ("hooks", "sandbox", "security", "auth", "policy", "router", "integrator", "verifier", "ledger")
_DIFF_CODE_SUFFIXES = frozenset({
    ".py", ".ts", ".tsx", ".js", ".jsx", ".go", ".rs", ".java", ".c", ".cpp", ".h", ".cs", ".rb", ".php",
    ".sql", ".sh", ".ps1",
})


def _diff_risk_priority(rel: str) -> int:
    norm = rel.replace("\\", "/").lower()
    parts = norm.split("/")
    name = parts[-1]
    stem = name.split(".", 1)[0]
    if (
        "migrations" in parts[:-1]
        or name in _DIFF_P0_NAMES
        or name in _DIFF_P0_LOCKFILES
        or any(stem.startswith(prefix) for prefix in _DIFF_P0_STEMS)
    ):
        return 0
    if "tests" in parts[:-1] or "__tests__" in parts[:-1]:
        return 2
    if "src" in parts[:-1] or Path(name).suffix in _DIFF_CODE_SUFFIXES:
        return 1
    return 3

# Sanitize any accidental author/model fingerprints in commit headers or diff headers
_REDACT_PATTERNS = [
    re.compile(r"(?i)\b(?:kimi[- ]?code(?:/[\w.-]+)?|kimi[- ]?(?:for-coding|k[23])[\w.-]*|k3\.1[- ]?pro(?:-highspeed)?|moonshot)\b"),
    re.compile(r"(?i)\b(claude[- ]?code|claude[- ]?opus[^\s]*|claude[- ]?sonnet[^\s]*|codex|gpt-6[^\s]*|deepseek[- ]?harness|antigravity)\b"),
    re.compile(r"(?im)^Author:.*$"),
    re.compile(r"(?im)^Co-Authored-By:.*$"),
    re.compile(r"(?im)^(?:Agent|Model|Family|Implementer|Generated[- ]By|Claimed[- ]Summary)\s*:.*$"),
]


@dataclass
class BlindReviewPack:
    pack_path: Path
    implementer_families: list[str] = field(default_factory=list)
    diff_files_count: int = 0
    truncated: bool = False
    omitted_files: list[str] = field(default_factory=list)
    integration_state_id: str | None = None
    diff_sha256: str = ""
    spec_digest: str = ""


def parse_blind_review_pack_metadata(pack_path: Path) -> dict[str, str]:
    with pack_path.open(encoding="utf-8") as stream:
        next(stream, None)
        fields = {}
        for line in stream:
            key, separator, value = line.rstrip("\n").partition(": ")
            if not separator:
                break
            fields[key] = value
    return fields


def _visible(rel: str, paths: list[str] | None) -> bool:
    return not is_secret_filename(Path(rel).name) and (not paths or path_matches_any(rel, paths))


def compute_spec_digest(briefs: list[TaskBrief]) -> str:
    """Deterministic 12-char sha1 over the selected tasks' acceptance criteria, non-goals and frozen paths.

    Binds a review verdict to the exact specification it judged (lightweight release binding): any AC change
    yields a different digest, so a stale review cannot silently vouch for a revised spec.
    """
    payload = [
        {
            "acceptance_criteria": [
                {"id": ac.id, "text": ac.text, "check": ac.check or "", "mode": ac.mode} for ac in b.acceptance_criteria
            ],
            "non_goals": list(b.non_goals),
            "frozen_paths": sorted(b.frozen_paths),
        }
        for b in briefs
    ]
    canonical = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    return hashlib.sha1(canonical.encode("utf-8")).hexdigest()[:12]


def _sanitize_text(text: str) -> str:
    out = text
    for pat in _REDACT_PATTERNS:
        out = pat.sub("[REDACTED_AUTHOR]", out)
    return out


def _is_probably_binary(data: bytes) -> bool:
    return b"\0" in data[:8000]


def _add_file_section(rel: str, data: bytes) -> str:
    """Render one untracked/new file as a unified add-file diff section."""
    header = f"diff --git a/{rel} b/{rel}\nnew file mode 100644\n--- /dev/null\n+++ b/{rel}\n"
    truncated = "\\ (truncated)\n" if len(data) > _MAX_UNTRACKED_FILE_BYTES else ""
    if _is_probably_binary(data):
        return header + f"Binary file {rel} not shown\n" + truncated
    text = data[:_MAX_UNTRACKED_FILE_BYTES].decode("utf-8", errors="replace")
    lines = text.splitlines()
    body = "".join(f"+{line}\n" for line in lines)
    return header + f"@@ -0,0 +1,{len(lines)} @@\n" + body + truncated


def _pathspec_batch_len(batch: list[str]) -> int:
    return sum(max(len(p), len(p.encode("utf-8", errors="replace"))) + 3 for p in batch)


def _chunk_diff_pathspecs(
    pairs: list[tuple[str, str]],
    *,
    max_paths: int = _DIFF_BATCH_MAX_PATHS,
    max_chars: int = _DIFF_BATCH_MAX_CHARS,
) -> list[list[str]]:
    """Group `(old, new)` pairs into argv-safe pathspec batches bounded by count and total char/byte length."""
    batches: list[list[str]] = []
    current: list[str] = []
    seen: set[str] = set()
    cur_len = 0
    for old, new in pairs:
        unit = [p for p in dict.fromkeys((old, new)) if p not in seen]
        if not unit:
            continue
        unit_len = _pathspec_batch_len(unit)
        if unit_len > max_chars:
            if current:
                batches.append(current)
                current = []
                seen = set()
                cur_len = 0
            batches.append(list(dict.fromkeys((old, new))))
            continue
        if current and (len(current) + len(unit) > max_paths or cur_len + unit_len > max_chars):
            batches.append(current)
            current = []
            seen = set()
            cur_len = 0
            unit = list(dict.fromkeys((old, new)))
            unit_len = _pathspec_batch_len(unit)
        current.extend(unit)
        seen.update(unit)
        cur_len += unit_len
    if current:
        batches.append(current)
    return batches


def _workspace_diff_git(project_root: Path, paths: list[str] | None, *refs: str) -> tuple[str, set[str]]:
    args = ["--literal-pathspecs", "-c", "core.quotePath=false", "diff", "--no-ext-diff", "--no-textconv", "--find-renames"]
    fields = iter(_run_git(project_root, [*args, "--name-status", "-z", *refs]).stdout.split("\0"))
    files: set[str] = set()
    pairs: list[tuple[str, str]] = []
    for status in filter(None, fields):
        old = next(fields)
        new = next(fields) if status.startswith(("R", "C")) else old
        if _visible(old, paths) and _visible(new, paths):
            files.add(new)
            pairs.append((old, new))
    sections: list[str] = []
    if pairs:
        # Batched content diff bounded by count and command-line length (keeps <=150 normal files in
        # ONE subprocess while avoiding Windows CreateProcess 32,767-char overflow on 400+ files).
        # If a single `(old, new)` pair exceeds `_DIFF_BATCH_MAX_CHARS`, `git diff` does not accept
        # `--pathspec-from-file`; fall back once to an argv-free `git diff` and select only visible `pairs`.
        by_target: dict[str, str] = {}
        header_to_pairs: dict[str, list[tuple[str, str]]] = {}
        for old, new in pairs:
            header_to_pairs.setdefault(f"diff --git a/{old} b/{new}", []).append((old, new))
        unscoped_loaded = False

        def _parse_diff_into(raw_diff: str) -> None:
            for chunk in re.split(r"(?m)^(?=diff --git )", raw_diff):
                if not chunk.startswith("diff --git "):
                    continue
                header = chunk.partition("\n")[0]
                cands = header_to_pairs.get(header)
                if cands:
                    if len(cands) == 1:
                        by_target[cands[0][1]] = chunk
                        continue
                    # Disambiguate colliding headers (e.g. `p -> q b/r.py` vs `p b/q -> r.py`)
                    # using unambiguous single-path metadata headers (`rename/copy to/from`, `---`/`+++`).
                    meta = chunk.partition("\n@@")[0]
                    meta_old = set(re.findall(r"(?m)^(?:rename|copy) from (.+)$", meta)) | set(
                        re.findall(r"(?m)^--- a/([^\t\n]+)", meta)
                    )
                    meta_new = set(re.findall(r"(?m)^(?:rename|copy) to (.+)$", meta)) | set(
                        re.findall(r"(?m)^\+\+\+ b/([^\t\n]+)", meta)
                    )
                    matched = [
                        (o, n) for o, n in cands
                        if (not meta_old or o in meta_old) and (not meta_new or n in meta_new)
                    ]
                    if len(matched) == 1:
                        by_target[matched[0][1]] = chunk
                    continue
                pair = re.fullmatch(r"diff --git a/(.+?) b/(.+)", header)
                if pair:
                    by_target[pair.group(2)] = chunk

        for batch in _chunk_diff_pathspecs(pairs):
            if _pathspec_batch_len(batch) > _DIFF_BATCH_MAX_CHARS:
                if not unscoped_loaded:
                    _parse_diff_into(_run_git(project_root, [*args, "--ignore-cr-at-eol", *refs]).stdout or "")
                    unscoped_loaded = True
                continue
            batched = _run_git(project_root, [*args, "--ignore-cr-at-eol", *refs, "--", *batch]).stdout or ""
            _parse_diff_into(batched)
        for old, new in pairs:
            section = by_target.get(new)
            if section is None:
                pair_specs = list(dict.fromkeys((old, new)))
                if _pathspec_batch_len(pair_specs) > _DIFF_BATCH_MAX_CHARS:
                    if not unscoped_loaded:
                        _parse_diff_into(_run_git(project_root, [*args, "--ignore-cr-at-eol", *refs]).stdout or "")
                        unscoped_loaded = True
                    section = by_target.get(new)
                else:
                    section = _run_git(project_root, [*args, "--ignore-cr-at-eol", *refs, "--", *pair_specs]).stdout or None
            if section:
                sections.append(section)
    if len(refs) > 1:
        return "\n".join(sections), files
    untracked_raw = _run_git(
        project_root, ["-c", "core.quotePath=false", "ls-files", "-z", "--others", "--exclude-standard"]
    ).stdout or ""
    budget = _MAX_DIFF_CHARS
    for rel in sorted(n for n in untracked_raw.split("\0") if n):
        if rel.split("/", 1)[0] in _SKIP_DIRS or not _visible(rel, paths):
            continue
        full = project_root / rel
        if is_reparse_or_symlink(full) or not full.is_file():
            continue
        files.add(rel)
        try:
            with full.open("rb") as stream:
                data = stream.read(_MAX_UNTRACKED_FILE_BYTES + 1) if budget > 0 else b""
                section = _add_file_section(rel, data)
                if len(data) > _MAX_UNTRACKED_FILE_BYTES or budget <= 0:
                    stream.seek(0)
                    digest = hashlib.file_digest(stream, "sha256").hexdigest()
                    section = section.removesuffix("\\ (truncated)\n") + f"\\ content-sha256 {digest}\n\\ (truncated)\n"
        except OSError:
            continue
        budget -= len(section)
        sections.append(section)
    return "\n".join(sections), files


def _workspace_diff_snapshot(project_root: Path, baseline: Path | None, paths: list[str] | None) -> tuple[str, set[str]]:
    import difflib

    current = {k: v for k, v in snapshot_directory_hashes(project_root).items() if _visible(k, paths) and k.split("/", 1)[0] not in _SKIP_DIRS}
    if baseline is None or not baseline.is_dir():
        listing = "\n".join(f"diff --git a/{rel} b/{rel}\n# workspace file: {rel}" for rel in sorted(current))
        return listing, set(current)
    before = {k: v for k, v in snapshot_directory_hashes(baseline).items() if _visible(k, paths) and k.split("/", 1)[0] not in _SKIP_DIRS}
    sections: list[str] = []
    files: set[str] = set()
    budget = _MAX_DIFF_CHARS
    for rel in sorted(before.keys() | current.keys()):
        if before.get(rel) == current.get(rel):
            continue
        files.add(rel)
        if budget <= 0:
            sections.append(f"diff --git a/{rel} b/{rel}\n# {before.get(rel)}..{current.get(rel)}\n\\ (truncated)\n")
            continue
        old = (baseline / rel).read_bytes() if rel in before else b""
        new = (project_root / rel).read_bytes() if rel in current else b""
        if _is_probably_binary(old) or _is_probably_binary(new):
            section = f"diff --git a/{rel} b/{rel}\nBinary file {rel} changed\n"
        else:
            diff = difflib.unified_diff(
                old.decode("utf-8", errors="replace").splitlines(),
                new.decode("utf-8", errors="replace").splitlines(),
                fromfile="/dev/null" if rel not in before else f"a/{rel}",
                tofile="/dev/null" if rel not in current else f"b/{rel}",
                lineterm="",
            )
            section = f"diff --git a/{rel} b/{rel}\n" + "\n".join(diff) + "\n"
        budget -= len(section)
        sections.append(section)
    return "\n".join(sections), files


def build_blind_review_pack(
    run_id: str,
    *,
    target: str = "integration",  # "integration" | "workspace_diff" | specific task_id
    ledger: Ledger,
    paths: OhBrosPaths | None = None,
    review_paths: list[str] | None = None,
) -> BlindReviewPack:
    """Build a sanitized blind review pack containing ONLY spec, observed diff, and observed checks.

    STRICTLY EXCLUDES: implementer `agent_id`, `model`, `family`, `claimed.summary`, and reasoning trace.
    """
    paths = paths or resolve_paths()
    validate_run_id(run_id)
    run_row = ledger.get_run(run_id)
    if run_row is None:
        raise KeyError(f"Run '{run_id}' not found.")

    tasks = ledger.list_tasks(run_id)
    run_dir = paths.runs_dir / run_id
    implementer_families: set[str] = set()
    goals: list[str] = []
    ac_lines: list[str] = []
    non_goals: list[str] = []
    observed_blocks: list[str] = []
    diff_text = ""
    diff_files: set[str] = set()
    state_id = None

    if target == "integration":
        from oh_bros.workspace.integrator import _integration_state_id

        # Only what actually landed on the integration branch (never merely `succeeded` work).
        selected_tasks = [
            t for t in tasks
            if t.get("integrated")
            and TaskBrief.model_validate_json(t["brief_json"]).access == AccessMode.WRITE
        ]
        # Compute integrated total diff if integration worktree exists
        int_wt_str = run_row.get("integration_worktree")
        base_commit = run_row.get("base_commit")
        if int_wt_str and Path(int_wt_str).is_dir():
            int_wt = Path(int_wt_str)
            state_id = _integration_state_id(run_dir, int_wt, git=bool(base_commit))
            diff_text, diff_files = (_workspace_diff_git(int_wt, review_paths, base_commit, "HEAD") if base_commit
                                     else _workspace_diff_snapshot(int_wt, run_dir / "baseline_snapshot", review_paths))
            if state_id != _integration_state_id(run_dir, int_wt, git=bool(base_commit)):
                raise ValueError("Integration changed during blind review pack generation.")
    elif target == "workspace_diff":
        # Player-Coach Module A: review the LIVE workspace (direct native edits + integrated changes).
        project_root = Path(run_row["project_root"])
        implementer_families.add(resolve_host_native_family(paths)[0])
        is_git, toplevel, _ = detect_git_repo(project_root)
        if is_git and toplevel:
            diff_text, ws_files = _workspace_diff_git(toplevel, review_paths, "HEAD")
        else:
            diff_text, ws_files = _workspace_diff_snapshot(project_root, run_dir / "baseline_snapshot", review_paths)
        diff_files.update(ws_files)
        selected_tasks = [
            t for t in tasks
            if t.get("integrated")
            and TaskBrief.model_validate_json(t["brief_json"]).access == AccessMode.WRITE
        ]
    else:
        selected_tasks = [t for t in tasks if t["task_id"] == target]
        if not selected_tasks:
            raise KeyError(f"Review target task '{target}' not found in run '{run_id}'.")

    selected_briefs: list[TaskBrief] = []
    for t in selected_tasks:
        implementer_families.add(str(t["family"]))
        brief = TaskBrief.model_validate_json(t["brief_json"])
        selected_briefs.append(brief)
        goals.append(f"- `{t['task_id']}`: {brief.goal}")
        for ac in brief.acceptance_criteria:
            ac_lines.append(f"- **{ac.id}**: {ac.text}" + (f" (`{ac.check}`)" if ac.check else ""))
        for ng in brief.non_goals:
            non_goals.append(f"- {ng}")

        if t.get("result_json"):
            res = json.loads(t["result_json"])
            obs = res.get("observed", {})
            if target == t["task_id"]:
                review_paths = brief.review_paths if review_paths is None else review_paths
                diff_files.update(obs.get("diff_files", []))
                diff_files.update(obs.get("untracked_files", []))
                if obs.get("diff_artifact_ref"):
                    dp = Path(obs["diff_artifact_ref"])
                    if dp.exists():
                        diff_text = dp.read_text(encoding="utf-8", errors="replace")

            chk_summary = [
                f"{c['id']}={'PASS' if c['passed'] else 'FAIL'}(rc={c['exit_code']})"
                for c in obs.get("checks", [])
            ]
            observed_blocks.append(
                f"- `{t['task_id']}`: checks=[{', '.join(chk_summary) or 'none'}], "
                f"reverted_violations={len(obs.get('reverted_violations', []))}, "
                f"test_tampering={obs.get('test_tampering_detected', False)}, "
                f"newly_failed={obs.get('newly_failed_cases', [])}"
            )

    reported = diff_files
    diff_files = {name for name in reported if _visible(name, review_paths)}
    patches: dict[str, str] = {}
    ordered_diff_files = sorted(diff_files, key=len, reverse=True)
    for chunk in re.split(r"(?m)^(?=diff --git )", diff_text):
        header = chunk.partition("\n")[0]
        if not header.startswith("diff --git a/"):
            continue
        if re.search(r"[^\n]diff --git [^\n]+\n(?:--- |Binary file )", chunk):
            continue  # Legacy snapshot patch with a missing file boundary.
        metadata = chunk.partition("\n@@")[0]
        meta_old = set(re.findall(r"(?m)^(?:rename|copy) from (.+)$", metadata)) | set(
            re.findall(r"(?m)^--- a/([^\t\n]+)", metadata)
        )
        meta_new = set(re.findall(r"(?m)^(?:rename|copy) to (.+)$", metadata)) | set(
            re.findall(r"(?m)^\+\+\+ b/([^\t\n]+)", metadata)
        )
        aliases = [*meta_old, *meta_new]
        candidates: list[tuple[str, str]] = []
        for cand in ordered_diff_files:
            suffix = f" b/{cand}"
            if header.endswith(suffix) and len(header) > len("diff --git a/") + len(suffix):
                cand_old = header[len("diff --git a/") : -len(suffix)]
                if (
                    _visible(cand_old, review_paths)
                    and (not meta_old or cand_old in meta_old)
                    and (not meta_new or cand in meta_new)
                    and all(name in (cand_old, cand) for name in aliases)
                ):
                    candidates.append((cand_old, cand))
        if not candidates:
            pair = re.fullmatch(r"diff --git a/(.+?) b/(.+)", header)
            if pair:
                cand_old, cand_new = pair.groups()
                if (
                    cand_new in diff_files
                    and _visible(cand_old, review_paths)
                    and all(name in (cand_old, cand_new) for name in aliases)
                ):
                    candidates.append((cand_old, cand_new))
        if len(candidates) > 1 and not aliases:
            self_matches = [c for c in candidates if c[0] == c[1]]
            if len(self_matches) == 1:
                candidates = self_matches
        if len(candidates) == 1:
            patches[candidates[0][1]] = chunk
    # No unlabeled `+`-only fallback: raw text is never attached without a verified `diff --git` /
    # `+++ b/<file>` boundary matching the target file.
    diff_parts = []
    omitted = sorted(diff_files.difference(patches))
    remaining = _MAX_DIFF_CHARS
    diff_hash = hashlib.sha256()
    for name, patch in sorted(patches.items(), key=lambda item: (_diff_risk_priority(item[0]), item[0])):
        section = _sanitize_text(patch)
        diff_hash.update(patch.encode("utf-8"))
        diff_parts.append(section[:remaining])
        if len(section) > remaining or not patch or patch.rstrip("\n").endswith("\n\\ (truncated)"):
            omitted.append(name)
        remaining = max(0, remaining - len(section))
    sanitized_diff = "".join(diff_parts)
    diff_sha256 = diff_hash.hexdigest()
    spec_digest = compute_spec_digest(selected_briefs)
    sections = [
        f"# Blind Review Pack (`run={run_id}`, `target={target}`)",
        f"review_target: {target}",
        f"diff_sha256: {diff_sha256}",
        f"spec_digest: {spec_digest}",
        f"integration_state_id: {state_id or ''}",
        f"truncated: {json.dumps(bool(omitted))}",
        f"omitted_files: {json.dumps(omitted)}",
        "",
        f"- **Spec Digest**: `{spec_digest}`",
        "",
        "> Author identity, model family, and self-reported summaries have been intentionally stripped.",
        "> Evaluate strictly against the specification, observed diff, and observed verification evidence.",
        "> Start with the diff in this pack first; limit exploratory repository file reads to at most 10 files so the review stays focused within budget.",
        "> Report at most 10 evidence-backed findings ordered by severity (`blocker > high > medium > low`).",
        "",
        "## Objective & Task Goals",
        f"- **Run Objective**: {run_row.get('objective') or '(see task goals)'}",
        *(goals or ["- *(none)*"]),
        "",
        "## Acceptance Criteria",
        *(ac_lines or ["- *(none specified)*"]),
        "",
        "## Non-Goals",
        *(non_goals or ["- *(none)*"]),
        "",
        "## Observed Verification Evidence (Hub-Verified)",
        *(observed_blocks or ["- *(none)*"]),
        "",
        f"## Observed Diff ({len(diff_files)} file(s))",
        "```diff",
        sanitized_diff or "(empty diff)",
        "```",
        "",
    ]

    content = "\n".join(sections)
    identity = hashlib.sha256(content.encode()).hexdigest()[:16]
    pack_path = run_dir / "reviews" / f"blind-{_TARGET_SAFE_RE.sub('_', target)[:80]}-{identity}.md"
    write_text_atomic(pack_path, content)
    return BlindReviewPack(
        pack_path=pack_path,
        implementer_families=sorted(implementer_families),
        diff_files_count=len(diff_files), truncated=bool(omitted), omitted_files=omitted,
        integration_state_id=state_id, diff_sha256=diff_sha256, spec_digest=spec_digest,
    )
