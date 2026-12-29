"""Host-bound, attempt-local workspaces for anonymous arena judges."""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import stat
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import Any, Literal

from oh_bros.contracts import (
    AccessMode, EffectiveContextPolicy, NormalizedEvent, TaskBrief, TaskRole, WorkerContextBudgetConfig,
)
from oh_bros.execution.tool_budget import ToolBudgetPlan, ToolBudgetSimStep, simulate_tool_budget_sequence
from oh_bros.paths import OhBrosPaths
from oh_bros.quality.blind_review import _arena_file, _arena_rubric, _run_intent_binding, parse_competing_group_target
from oh_bros.quality.review_pack_meta import _reject_duplicate_json_keys
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.isolation import (
    PreparedWorkspace, WorkspaceSnapshotError, _sha256_regular_file_nofollow, is_reparse_or_symlink,
)


def is_arena_review(brief: TaskBrief) -> bool:
    return (brief.access == AccessMode.READ_ONLY and brief.role == TaskRole.VERIFY_REVIEW
            and not brief.files and parse_competing_group_target(brief.review_target) is not None)


def resolve_bound_arena_pack(
    refs: Sequence[Path | str], *, run_id: str, run_dir: Path, brief: TaskBrief, ledger: Ledger, paths: OhBrosPaths,
) -> tuple[Path | None, dict[str, str]]:
    """Validate only the last matching prepared reference. Never fall back to another snapshot."""
    from oh_bros.runner import _select_arena_pack

    group = parse_competing_group_target(brief.review_target)
    if brief.role != TaskRole.VERIFY_REVIEW or group is None or run_dir != paths.runs_dir / run_id:
        return None, {}
    try:
        row = ledger.get_run(run_id)
        revision, objective = _run_intent_binding(row if isinstance(row, Mapping) else None)
        return _select_arena_pack(
            [Path(ref) for ref in refs], run_dir, str(brief.review_target), group,
            intent_revision=revision, effective_objective_sha256=objective,
            live_rubric_sha256=hashlib.sha256(_arena_rubric(brief).encode()).hexdigest(),
        )
    except Exception:
        return None, {}


def _attempt_dir(run_dir: Path, task_id: str, attempt: int) -> Path:
    if not re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9_.-]*", task_id) or type(attempt) is not int or attempt < 1:
        raise WorkspaceSnapshotError("Invalid arena attempt")
    root = run_dir / "tasks" / task_id / f"a{attempt}"
    if ".." in root.parts or any(is_reparse_or_symlink(p) for p in (run_dir.parent, run_dir, root.parent.parent, root.parent, root)):
        raise WorkspaceSnapshotError("Unsafe arena attempt directory")
    return root


def _regular(path: Path) -> os.stat_result:
    info = path.lstat()
    if is_reparse_or_symlink(path) or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise WorkspaceSnapshotError("Unsafe arena file")
    return info


def _part_name(key: str) -> str:
    name = key.removeprefix("parts/")
    if (not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", name) or name.endswith(".")
            or re.fullmatch(r"(?i:con|prn|aux|nul|com\d|lpt\d)", name.split(".")[0])):
        raise WorkspaceSnapshotError("Invalid arena part name")
    return name


def _digest(record: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(record, sort_keys=True).encode()).hexdigest()


def read_workspace_record(run_dir: Path, path: Path) -> dict[str, Any]:
    """Load host metadata with the same single-link, bounded read as the sealed pack."""
    record = json.loads(_arena_file(run_dir, path, 16 << 20), object_pairs_hook=_reject_duplicate_json_keys)
    if not isinstance(record, dict):
        raise WorkspaceSnapshotError("Invalid read-only workspace record")
    return record


def allocate_arena_view(
    *, run_dir: Path, task_id: str, attempt: int, project_root: Path, pack_sha256: str, delivery_id: str,
    parts: Mapping[str, bytes] | tuple[()] = (),
) -> PreparedWorkspace:
    root = _attempt_dir(run_dir, task_id, attempt)
    if not re.fullmatch("[a-f0-9]{64}", pack_sha256) or not delivery_id:
        raise WorkspaceSnapshotError("Invalid arena delivery binding")
    root.mkdir(parents=True, exist_ok=True)
    manifest = root / "arena_view.json"
    if is_reparse_or_symlink(manifest) or manifest.exists():
        _regular(manifest)
    view = root / f"arena-view-{secrets.token_hex(6)}"
    view.mkdir(mode=0o700)
    try:
        expected: dict[str, str] = {}
        if parts:
            folder = view / "parts"
            folder.mkdir(mode=0o700)
            for key, data in parts.items():
                entry = folder / _part_name(key)
                with entry.open("xb") as stream:
                    stream.write(data)
                _regular(entry)
                entry.chmod(0o400)
                expected[entry.relative_to(view).as_posix()] = hashlib.sha256(data).hexdigest()
            folder.chmod(0o500)
        view.chmod(0o500)
        record: dict[str, Any] = {
            "view_kind": "arena", "view_id": view.name, "delivery_id": delivery_id, "pack_sha256": pack_sha256,
            "expected_files": expected, "attempt": attempt, "readonly": True, "worktree_path": str(view),
        }
        record["state_digest"] = _digest(record)
        write_text_atomic(manifest, json.dumps(record))
        return PreparedWorkspace("arena_view", view, project_root, disposable=True, readonly_manifest=manifest)
    except BaseException:
        cleanup_arena_view(root.parent, view)
        raise


def _entries(view: Path, *, readonly: bool) -> tuple[list[Path], list[Path]]:
    """Inspect the entire shallow tree before making any changes to permissions."""
    dirs = [view]
    files = []
    for folder in dirs:
        if is_reparse_or_symlink(folder) or not folder.is_dir():
            raise WorkspaceSnapshotError("Missing or unsafe arena directory")
        if readonly and os.name != "nt" and folder.stat().st_mode & 0o222:
            raise WorkspaceSnapshotError("Writable arena directory")
        for path in folder.iterdir():
            if folder == view and path.name == "parts":
                dirs.append(path)
                continue
            info = _regular(path)
            if readonly and (folder == view or info.st_mode & 0o222):
                raise WorkspaceSnapshotError("Unexpected or writable arena file")
            files.append(path)
    return dirs, files


def _verified_record(*, run_dir: Path, task_id: str, attempt: int, view: Path) -> dict[str, Any]:
    root = _attempt_dir(run_dir, task_id, attempt)
    if view.parent != root or not re.fullmatch("arena-view-[0-9a-f]{12}", view.name):
        raise WorkspaceSnapshotError("Arena view outside its bound attempt")
    try:
        record = read_workspace_record(run_dir, root / "arena_view.json")
        digest = record.pop("state_digest")
        if (record["view_kind"] != "arena" or record["view_id"] != view.name or record["attempt"] != attempt
                or record["worktree_path"] != str(view) or record["readonly"] is not True
                or not re.fullmatch("[a-f0-9]{64}", record["pack_sha256"])
                or not isinstance(record["delivery_id"], str) or not record["delivery_id"] or digest != _digest(record)):
            raise WorkspaceSnapshotError("Stale arena binding")
        expected = record["expected_files"]
        dirs, files = _entries(view, readonly=True)
        if (not isinstance(expected, dict) or len(dirs) != 1 + bool(expected)
                or {p.relative_to(view).as_posix() for p in files} != set(expected)):
            raise WorkspaceSnapshotError("Arena file set changed")
        for path in files:
            if _sha256_regular_file_nofollow(path, view.resolve()) != expected["parts/" + _part_name(path.name)]:
                raise WorkspaceSnapshotError("Arena content changed")
        return dict(record, state_digest=digest)
    except (OSError, ValueError, KeyError, TypeError, RecursionError) as exc:
        raise WorkspaceSnapshotError("Missing or invalid arena view") from exc


def verify_arena_view(*, run_dir: Path, task_id: str, attempt: int, view: Path) -> dict[str, Any]:
    record = _verified_record(run_dir=run_dir, task_id=task_id, attempt=attempt, view=view)
    return {key: record[key] for key in (
        "view_kind", "view_id", "delivery_id", "pack_sha256", "worktree_path", "state_digest",
    )}


def arena_read_path(*, run_dir: Path, task_id: str, attempt: int, view: Path, raw: str) -> Path | None:
    """Receipts name only verified files in this judge's view, including for relative reads."""
    path = Path(raw.replace("\\", "/"))
    if ".." in path.parts or (path.anchor and not path.is_absolute()):
        return None
    try:
        relative = (view / path).relative_to(view).as_posix()
        record = _verified_record(run_dir=run_dir, task_id=task_id, attempt=attempt, view=view)
    except (ValueError, OSError, WorkspaceSnapshotError):
        return None
    return view / relative if relative in record["expected_files"] else None


def cleanup_arena_view(task_dir: Path, view: Path) -> None:
    if (view.parent.parent != task_dir or not re.fullmatch(r"a[1-9][0-9]*", view.parent.name)
            or not re.fullmatch(r"arena-view-[0-9a-f]{12}", view.name) or ".." in view.parts):
        return
    try:
        if any(is_reparse_or_symlink(p) for p in (view.parent, *view.parent.parents)):
            return
        dirs, files = _entries(view, readonly=False)
        for folder in dirs:
            folder.chmod(0o700)
        for path in files:
            _regular(path)
            if os.name == "nt":
                path.chmod(0o600)
            path.unlink()
        for folder in reversed(dirs):
            folder.rmdir()
    except (OSError, WorkspaceSnapshotError):
        # Never fall back to a recursive delete on an untrusted tree.
        return


@dataclass(frozen=True)
class ArenaChunk:
    index: int
    label: str
    relative_path: str
    start_byte: int
    end_byte: int
    utf8_bytes: int
    line_count: int
    sha256: str


@dataclass(frozen=True)
class ArenaReadReceipt:
    delivery_id: str
    round_id: str
    session_id: str
    call_id: str
    chunk_index: int
    path: str
    arguments_complete: bool
    result_ok: bool
    returned_bytes: int
    returned_sha256: str
    proof_kind: str


@dataclass(frozen=True)
class ArenaDeliveryPlan:
    run_id: str
    task_id: str
    attempt: int
    delivery_id: str
    round_id: str
    pack_sha256: str
    prompt_sha256: str
    mode: Literal["full_inline", "chunks", "unavailable"]
    transport: str
    view_id: str
    chunks: Sequence[ArenaChunk] = ()
    round_robin_order: Sequence[int] = ()
    binding_sha256: str = ""
    candidates: Mapping[str, tuple[int, str]] = field(default_factory=dict)
    inline_verified: bool = False
    admission_reason: str = ""
    window_source: str = ""

    @property
    def attempt_key(self) -> tuple[str, str, int]:
        return self.run_id, self.task_id, self.attempt

    @property
    def delivery_key(self) -> tuple[str, str, int, str]:
        return *self.attempt_key, self.delivery_id

    @property
    def round_key(self) -> tuple[str, str, int, str, str]:
        return *self.delivery_key, self.round_id


@dataclass(frozen=True)
class ArenaDeliveryEvaluation:
    coverage_ok: bool
    delivery_mode: str
    delivery_digest: str
    candidates_total: int
    candidates_covered: int
    missing_labels: list[str]
    reasons: list[str]
    receipts: list[ArenaReadReceipt]
    delivered_sha256: str


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def chunk_arena_body(
    canonical_body: bytes, *, label: str, chunk_bytes: int = 65_536, chunk_lines: int = 512,
    chunk_line_bytes: int | None = None,
) -> tuple[list[ArenaChunk], dict[str, bytes]]:
    cap = chunk_bytes if chunk_line_bytes is None else min(chunk_bytes, chunk_line_bytes)
    if min(cap, chunk_lines) < 1:
        raise ValueError("invalid arena chunk limits")
    parts: dict[str, bytes] = {}
    chunks: list[ArenaChunk] = []
    start = lines = 0

    def emit(end: int) -> None:
        nonlocal start, lines
        data = canonical_body[start:end]
        data.decode("utf-8", "strict")
        index = len(chunks) + 1
        path = f"parts/p{index:06d}.md"
        parts[path] = data
        chunks.append(ArenaChunk(index, label, path, start, end, len(data), lines, _sha(data)))
        start, lines = end, 0

    pos = 0
    for match in re.finditer(rb"\r\n?|\n|\Z", canonical_body):
        end = match.end()
        if end == pos:
            break
        if lines and (lines == chunk_lines or end - start > chunk_bytes or end - pos > cap):
            emit(pos)
        while end - pos > cap:
            cut = pos + cap
            while cut > pos and canonical_body[cut] & 0xC0 == 0x80:
                cut -= 1
            if cut == pos:
                raise ValueError("arena byte limit smaller than UTF-8 scalar")
            if cut > pos + 1 and canonical_body[cut-1:cut+1] == b"\r\n":
                cut -= 1
            lines = 1
            emit(cut)
            pos = cut
        lines += 1
        pos = end
    if lines:
        emit(pos)
    return chunks, parts


def _waterfill(sizes: Sequence[int], budget: int) -> list[int]:
    shares = [0] * len(sizes)
    for left, i in zip(range(len(sizes), 0, -1), sorted(range(len(sizes)), key=sizes.__getitem__), strict=True):
        shares[i] = min(sizes[i], budget // left)
        budget -= shares[i]
    return shares


def _sample(data: bytes, limit: int) -> str:
    if len(data) <= limit:
        return data.decode()
    marker = b"\n...\n" if limit >= 32 else b""
    width = (limit - 2 * len(marker)) // 3
    middle = (len(data) - width) // 2
    return marker.decode().join(part.decode("utf-8", "ignore") for part in (
        data[:width], data[middle:middle + width], data[len(data) - width:],
    ))


_SECTIONS = ("目标对齐", "架构边界", "AC 对照", "风险反例", "落地对比", "待决策", "Rationale")


def _preview_sections(body: bytes) -> list[tuple[str, bytes]]:
    text = body.decode()
    headings = list(re.finditer(r"(?m)^#{1,6}[ \t]+(.+)$", text))
    sections: dict[str, bytes] = {}
    for i, heading in enumerate(headings):
        for name in _SECTIONS:
            if name.replace(" ", "").casefold() in heading[1].replace(" ", "").casefold():
                end = headings[i + 1].start() if i + 1 < len(headings) else len(text)
                sections.setdefault(name, text[heading.end():end].strip().encode())
                break
    if not sections:
        return [("", body)]
    return [(f"### {name}\n" + ("" if name in sections else "section_missing\n"), sections.get(name, b""))
            for name in _SECTIONS]


def build_symmetric_arena_preview(bodies: Mapping[str, bytes], *, total_preview_bytes: int) -> dict[str, str]:
    groups = [_preview_sections(body) for body in bodies.values()]
    sizes = [sum(len(title.encode()) + len(data) + 1 for title, data in group) - 1 for group in groups]
    limits = _waterfill(sizes, max(total_preview_bytes, 0))
    result = {}
    for label, group, limit in zip(bodies, groups, limits, strict=True):
        overhead = sum(len(title.encode()) + 1 for title, _ in group) - 1
        if limit < overhead:
            result[label] = _sample(bodies[label], limit)
            continue
        shares = _waterfill([len(data) for _, data in group], limit - overhead)
        result[label] = "\n".join(title + _sample(data, n) for (title, data), n in zip(group, shares, strict=True))
    return result


@dataclass(frozen=True)
class ArenaAdmission:
    allowed: bool
    window_source: str
    reason: str = ""


def admit_arena_context_and_budget(
    plan: ArenaDeliveryPlan, *, prompt_text: str, policy: EffectiveContextPolicy,
    worker: WorkerContextBudgetConfig, tool_budget: ToolBudgetPlan, fresh_session: bool,
    mandatory_overflow: bool, history_bytes: int = 0,
) -> ArenaAdmission:
    """Use UTF-8 bytes as a conservative text token bound. Never infer a missing window."""
    prompt_bytes = len(prompt_text.encode("utf-8"))
    window = policy.context_window_tokens
    known = policy.window_source in ("reported", "configured") and window is not None and window > 0
    source = policy.window_source if known else "byte_fallback"
    if mandatory_overflow or prompt_bytes > min(
        worker.arena_inline_prompt_bytes, worker.prompt_bytes_by_role.get("verify_review", 131_072),
    ):
        return ArenaAdmission(False, source, "arena_prompt_overflow")
    if not known:
        if (plan.mode != "full_inline" or not fresh_session or history_bytes
                or prompt_bytes > worker.arena_unknown_window_inline_bytes):
            return ArenaAdmission(False, source, "arena_unknown_window")
        return ArenaAdmission(True, source)
    if plan.mode == "unavailable" or history_bytes < 0:
        return ArenaAdmission(False, source, "arena_delivery_unavailable")

    steps: list[ToolBudgetSimStep] = []
    if "kimi" in plan.transport.lower() and len(prompt_text) > 12_000:
        steps.append(ToolBudgetSimStep(prompt_bytes, kimi_prompt_read=True))
    if plan.mode == "chunks":
        steps.extend(ToolBudgetSimStep(plan.chunks[i - 1].utf8_bytes) for i in plan.round_robin_order)
        # Reserve two serial verification calls with small result bodies.
        steps.extend([ToolBudgetSimStep(1024)] * 2)
        simulation = simulate_tool_budget_sequence(
            tool_budget, prompt_text=prompt_text, steps=steps, adapter_kind=plan.transport,
        )
        if not simulation.feasible:
            reason = ("arena_replay_budget_exceeded" if simulation.reason == "adaptive_replay_limit"
                      else "arena_tool_budget_insufficient")
            return ArenaAdmission(False, source, reason)
    # Allow 4096 tokens each for system instructions and generated output.
    required_tokens = prompt_bytes + history_bytes + sum(step.result_bytes for step in steps) + 8192
    if window is None or required_tokens > int(window * policy.pressure_ratio.high):
        return ArenaAdmission(False, source, "arena_context_window_exceeded")
    return ArenaAdmission(True, source)


def prepare_arena_chunks(
    plan: ArenaDeliveryPlan, run_dir: Path, catalog: Sequence[Mapping[str, Any]], *,
    chunk_bytes: int = 65_536, chunk_lines: int = 512,
) -> tuple[ArenaDeliveryPlan, dict[str, bytes], dict[str, bytes]]:
    bodies, parts = {}, {}
    chunks: list[ArenaChunk] = []
    by_label: list[list[int]] = []
    for item in catalog:
        label, slug = item["label"], item["label_slug"]
        if not re.fullmatch("[a-z0-9-]+", slug) or label in bodies:
            raise ValueError("invalid arena label")
        path = run_dir / "arena" / "snapshots" / plan.binding_sha256 / "bodies" / f"{slug}.bin"
        body = _arena_file(run_dir, path, item["full_bytes"])
        if (len(body), _sha(body)) != plan.candidates[label]:
            raise ValueError("arena_body_mismatch")
        bodies[label] = body
        local_chunks, files = chunk_arena_body(body, label=label, chunk_bytes=chunk_bytes, chunk_lines=chunk_lines)
        by_label.append([])
        for chunk in local_chunks:
            n = len(chunks) + 1
            name = f"parts/p{n:06d}.md"
            chunks.append(replace(chunk, index=n, relative_path=name))
            parts[name] = files[chunk.relative_path]
            by_label[-1].append(n)
    order = [row[i] for i in range(max(map(len, by_label), default=0)) for row in by_label if i < len(row)]
    return replace(plan, mode="chunks", chunks=chunks, round_robin_order=order), bodies, parts


_PATH_KEYS = {"path", "file_path", "filePath", "AbsolutePath", "absolute_path"}
_ARG_KEYS = {"arguments", "args", "input", "rawInput", "parameters", "tool_input"}
_PARTIAL = {"offset", "limit", "start_line", "end_line", "range", "pages", "startLine", "endLine"}


def _read_argument(event: NormalizedEvent) -> tuple[str, bool]:
    raw = event.raw or {}
    tool = event.tool_name or ""
    if raw.get("type") == "assistant":
        message = raw.get("message")
        content = message.get("content") if isinstance(message, dict) else None
        if not isinstance(content, list):
            return "", False
        matches = [b for b in content if isinstance(b, dict) and b.get("type") == "tool_use"
                   and b.get("id") == event.call_id]
        if len(matches) != 1:
            return "", False
        raw = matches[0]
        tool = raw.get("name", "")
    elif isinstance(raw.get("item"), dict):
        raw = raw["item"]
        if tool in ("tool_call", "mcp_tool_call"):
            tool = raw.get("tool", "")
    elif isinstance(raw.get("function"), dict):
        raw = raw["function"]
    elif isinstance(raw.get("step_update"), dict):
        raw = raw["step_update"]
    elif isinstance(raw.get("tool_call"), dict):
        raw = raw["tool_call"]
    for key in ("tool_info", "readToolCall"):
        if isinstance(raw.get(key), dict):
            raw = raw[key]
    if str(tool).casefold() not in ("read", "readfile", "read_file", "view_file"):
        return "", False
    keys = raw.keys() & _ARG_KEYS
    if len(keys) > 1 or (keys and raw.keys() & (_PATH_KEYS | _PARTIAL)):
        return "", False
    args = raw[next(iter(keys))] if keys else raw
    if isinstance(args, str):
        try:
            args = json.loads(args, object_pairs_hook=_reject_duplicate_json_keys)
        except (ValueError, RecursionError):
            return "", False
    if not isinstance(args, dict) or len(paths := args.keys() & _PATH_KEYS) != 1:
        return "", False
    value = args[next(iter(paths))]
    return (value, len(args) == 1) if isinstance(value, str) else ("", False)


def _exact_result(text: str | None, expected: bytes) -> bool:
    if text is None:
        return False
    raw = text.encode("utf-8", "surrogatepass")
    if raw == expected:
        return True
    # Only remove a numbered gutter when every physical line and terminator matches.
    lines = raw.splitlines(keepends=True)
    original = expected.splitlines(keepends=True)
    if len(lines) != len(original):
        return False
    for n, (line, data) in enumerate(zip(lines, original, strict=True), 1):
        if not line.endswith(data) or not re.fullmatch(
            rb"[ \t]*" + str(n).encode() + rb"(?:[|:\t ]|\xe2\x86\x92) ?", line[:-len(data)],
        ):
            return False
    return True


def _successful(event: NormalizedEvent) -> bool:
    raw = event.raw or {}
    for item in (raw, raw.get("rawOutput"), raw.get("result"), raw.get("item"), raw.get("step_update")):
        if isinstance(item, dict) and (item.get("is_error") or item.get("isError") or item.get("error")
                or str(item.get("status") or item.get("state")).casefold() in ("error", "failed", "cancelled", "canceled")):
            return False
    return type(event.exit_code) is int and event.exit_code == 0


def kimi_prompt_read(events: Sequence[NormalizedEvent], path: Path, prompt: bytes) -> bool:
    calls: dict[str, bool] = {}
    for ev in events:
        if not ev.call_id:
            continue
        if ev.kind == "tool_start":
            name, complete = _read_argument(ev)
            candidate = Path(name.replace("\\", "/"))
            calls[ev.call_id] = (ev.call_id not in calls and complete and candidate in (
                path.absolute(), Path("prompt_in/task_prompt.md"),
            ))
        elif ev.kind == "tool_end" and calls.pop(ev.call_id, False):
            # Kimi role=tool frames have no exit field. Require the full exact payload as well.
            if ev.exit_code is None and (ev.raw or {}).get("role") == "tool":
                ev = replace(ev, exit_code=0)
            if _successful(ev) and _exact_result(ev.text, prompt):
                return True
    return False


class ArenaDeliveryObserver:
    """Consume one dispatch's parsed frames. Never carry pending calls into another round."""

    def __init__(
        self, plan: ArenaDeliveryPlan, view_dir: Path, session_id: str, round_id: str | None = None,
    ) -> None:
        self.plan = plan
        self.view_dir = view_dir
        self.session_id = session_id
        self.round_id = round_id if round_id is not None else plan.round_id
        self.receipts: list[ArenaReadReceipt] = []
        self._paths = {c.relative_path: c for c in plan.chunks}
        self._pending: dict[str, tuple[ArenaChunk, bool]] = {}
        self._seen: set[str] = set()

    def inherit(self, previous: ArenaDeliveryObserver) -> None:
        if (self.plan.delivery_key == previous.plan.delivery_key and self.session_id
                and self.session_id == previous.session_id and self.plan.view_id == previous.plan.view_id
                and self.plan.chunks == previous.plan.chunks and self.plan.pack_sha256 == previous.plan.pack_sha256
                and self.plan.binding_sha256 == previous.plan.binding_sha256
                and self.plan.round_id != previous.plan.round_id):
            self.receipts.extend(r for r in previous.receipts if r.proof_kind == "exact_result")
            self._seen.update(previous._seen)

    def _staged(self, chunk: ArenaChunk) -> bytes | None:
        if not re.fullmatch(r"parts/p[0-9]{6}\.md", chunk.relative_path):
            return None
        try:
            data = _arena_file(self.view_dir, self.view_dir / chunk.relative_path, chunk.utf8_bytes)
        except (ValueError, OSError):
            return None
        if len(data) == chunk.utf8_bytes and _sha(data) == chunk.sha256:
            return data
        return None

    def observe(self, event: NormalizedEvent, *, round_id: str | None = None) -> None:
        call = event.call_id
        if (not call or not call.strip() or self.plan.mode != "chunks" or self.round_id != self.plan.round_id
                or (round_id is not None and round_id != self.round_id)
                or (event.session_id and event.session_id != self.session_id)):
            return
        if event.kind == "tool_start":
            if call in self._seen:
                self._pending.pop(call, None)
                return
            self._seen.add(call)
            name, complete = _read_argument(event)
            path = Path(name.replace("\\", "/"))
            if ".." in path.parts or (path.anchor and not path.is_absolute()):
                return
            try:
                relative = (self.view_dir / path).relative_to(self.view_dir).as_posix()
            except ValueError:
                return
            if chunk := self._paths.get(relative):
                self._pending[call] = chunk, complete
        elif event.kind == "tool_end" and (pending := self._pending.pop(call, None)):
            chunk, complete = pending
            ok = _successful(event)
            data = self._staged(chunk) if complete and ok else None
            exact = data is not None and _exact_result(event.text, data)
            returned = data if exact and data is not None else (event.text or "").encode("utf-8", "surrogatepass")
            self.receipts.append(ArenaReadReceipt(
                self.plan.delivery_id, self.round_id, self.session_id, call, chunk.index, chunk.relative_path,
                complete, ok, len(returned), _sha(returned), "exact_result" if exact else "",
            ))

    def _covered(self, label: str, expected: tuple[int, str] | None, proven: set[int]) -> bool:
        chunks = sorted((c for c in self.plan.chunks if c.label == label), key=lambda c: c.start_byte)
        end = 0
        digest = hashlib.sha256()
        for c in chunks:
            if c.index not in proven or c.start_byte != end or c.end_byte != end + c.utf8_bytes:
                return False
            data = self._staged(c)
            if data is None:
                return False
            digest.update(data)
            end = c.end_byte
        return bool(chunks) and (expected is None or (end, digest.hexdigest()) == expected)

    def evaluate_delivery(
        self, *, transport_ok: bool, view_verified: bool, post_run_chunks_intact: bool,
    ) -> ArenaDeliveryEvaluation:
        plan = self.plan
        reasons = [plan.admission_reason] if plan.admission_reason else []
        if not transport_ok or self.round_id != plan.round_id:
            reasons.append("arena_transport_unconfirmed")
        mode = plan.mode
        if mode == "chunks":
            transport = plan.transport.casefold().replace("_", "").replace("-", "")
            if not transport or transport.startswith(("genericcli", "native")):
                mode = "unavailable"
            if not view_verified or not post_run_chunks_intact or plan.view_id != self.view_dir.name:
                reasons.append("arena_view_changed")
            if len(self._paths) != len(plan.chunks) or len({c.index for c in plan.chunks}) != len(plan.chunks):
                reasons.append("arena_ambiguous_chunks")
        if mode == "unavailable":
            reasons.append("arena_delivery_unavailable")
        labels = list(plan.candidates) or list(dict.fromkeys(c.label for c in plan.chunks))
        proven = {r.chunk_index for r in self.receipts if r.proof_kind == "exact_result"
                  and r.delivery_id == plan.delivery_id and r.session_id == self.session_id
                  and r.arguments_complete and r.result_ok and (chunk := self._paths.get(r.path))
                  and (r.chunk_index, r.returned_bytes, r.returned_sha256) == (chunk.index, chunk.utf8_bytes, chunk.sha256)}
        covered = []
        if not reasons:
            if mode == "full_inline" and plan.inline_verified:
                covered = labels
            elif mode == "chunks":
                covered = [label for label in labels if self._covered(label, plan.candidates.get(label), proven)]
        missing = [label for label in labels if label not in covered]
        if missing or not labels:
            reasons.append("arena_candidates_missing")
        delivered = _digest({"plan": asdict(plan), "receipts": [asdict(r) for r in self.receipts],
                             "covered": covered, "reasons": reasons})
        digest = _sha(f"{plan.binding_sha256}:{plan.task_id}:{plan.attempt}:{plan.delivery_id}:{delivered}".encode())
        return ArenaDeliveryEvaluation(not reasons, mode, digest, len(labels), len(covered), missing,
                                       reasons, list(self.receipts), delivered)
