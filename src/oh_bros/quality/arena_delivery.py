"""Host-bound, attempt-local workspaces for anonymous arena judges."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any

from oh_bros.check_rules import _reject_duplicate_json_keys
from oh_bros.contracts import (
    AccessMode, NormalizedEvent, TaskBrief, TaskRole,
    ArenaAdmission as ArenaAdmission,
    ArenaChunk as ArenaChunk,
    ArenaDeliveryEvaluation as ArenaDeliveryEvaluation,
    ArenaDeliveryPlan as ArenaDeliveryPlan,
    ArenaReadReceipt as ArenaReadReceipt,
)
from oh_bros.paths import OhBrosPaths
from oh_bros.quality.blind_review import (
    _arena_file, _arena_rubric, _contract_spec_digest, _run_intent_binding, pack_manifest_path,
    parse_blind_review_pack_metadata, parse_competing_group_target, read_arena_snapshot,
)
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.isolation import (
    _attempt_dir as _attempt_dir,
    _digest as _digest,
    _entries as _entries,
    _part_name as _part_name,
    _regular as _regular,
    _verified_record as _verified_record,
    allocate_arena_view as allocate_arena_view,
    arena_read_path as arena_read_path,
    cleanup_arena_view as cleanup_arena_view,
    is_reparse_or_symlink,
    read_workspace_record as read_workspace_record,
    verify_arena_view as verify_arena_view,
)

_DEFAULT_MAX_MANIFEST_BYTES = 16 * 1024 * 1024


def is_arena_review(brief: TaskBrief) -> bool:
    return (brief.access == AccessMode.READ_ONLY and brief.role == TaskRole.VERIFY_REVIEW
            and not brief.files and parse_competing_group_target(brief.review_target) is not None)


def _select_arena_pack(
    refs: Sequence[Path], run_dir: Path, target: str, group_name: str,
    *, intent_revision: int = 0, effective_objective_sha256: str = "",
    live_rubric_sha256: str | None = None, is_link: Callable[[Path], bool] | None = None,
) -> tuple[Path | None, dict[str, str]]:
    # The prepared pack pins the judge's rubric and anonymous ordering, not a Git state.
    if is_link is None:
        is_link = is_reparse_or_symlink
    reviews = run_dir / "reviews"
    ref = next((p for p in reversed(refs) if p.name.startswith(f"blind-arena-{group_name}-")), None)
    if ref is None or ref.parent != reviews:
        return None, {}
    try:
        sidecar = pack_manifest_path(ref)
        if any(is_link(path) for path in (run_dir, reviews, ref, sidecar)):
            return None, {}
        manifest = json.loads(_arena_file(run_dir, sidecar, _DEFAULT_MAX_MANIFEST_BYTES),
                              object_pairs_hook=_reject_duplicate_json_keys)
        binding = manifest["arena_binding_sha256"]
        if not isinstance(binding, str) or not re.fullmatch("[a-f0-9]{64}", binding):
            return None, {}
        if live_rubric_sha256 is not None and live_rubric_sha256 != manifest["rubric_sha256"]:
            return None, {}
        snapshot = run_dir / "arena" / "snapshots" / binding
        if any(is_link(path) for path in (
            snapshot.parent.parent, snapshot.parent, snapshot, snapshot / "meta.json",
        )):
            return None, {}
        frozen = read_arena_snapshot(run_dir, group_name, binding, expected_manifest=manifest)
        data = _arena_file(run_dir, ref, _DEFAULT_MAX_MANIFEST_BYTES)
        digest = hashlib.sha256(data).hexdigest()
        if digest != frozen["pack_sha256"] or ref.name != f"blind-arena-{group_name}-{digest[:16]}.md":
            return None, {}
        meta = parse_blind_review_pack_metadata(ref, arena_source=(data, manifest))
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, AttributeError):
        return None, {}
    bindings = (
        "review_target", "diff_sha256", "spec_digest", "contract_spec_digest", "contract_sha256",
        "arena_binding_sha256", "rubric_sha256", "candidate_set_sha256", "arena_snapshot_sha256",
    )
    if meta.get("review_target") != target or any(not meta.get(k) or manifest.get(k) != meta[k] for k in bindings):
        return None, {}
    if not isinstance(manifest.get("review_policy_digest"), str) or manifest["review_policy_digest"] != meta.get(
        "review_policy_digest"
    ):
        return None, {}
    if intent_revision > 0 or effective_objective_sha256:
        if meta["contract_spec_digest"] != _contract_spec_digest(
            meta["spec_digest"], meta["contract_sha256"], meta["review_policy_digest"],
            intent_revision=intent_revision, effective_objective_sha256=effective_objective_sha256,
        ):
            return None, {}
    if any(manifest.get(key) != [] for key in ("target_diff_files", "omitted_files", "p0_p1_omitted_files")):
        return None, {}
    if any(manifest.get(key) != {} for key in ("approved_checks", "approved_check_specs")):
        return None, {}
    if manifest.get("integration_state_id") == meta.get("integration_state_id") == "":
        meta["pack_sha256"] = digest
        return ref, meta
    return None, {}


def resolve_bound_arena_pack(
    refs: Sequence[Path | str], *, run_id: str, run_dir: Path, brief: TaskBrief, ledger: Ledger, paths: OhBrosPaths,
    is_link: Callable[[Path], bool] | None = None,
) -> tuple[Path | None, dict[str, str]]:
    """Validate only the last matching prepared reference. Never fall back to another snapshot."""
    group = parse_competing_group_target(brief.review_target)
    if brief.role != TaskRole.VERIFY_REVIEW or group is None or run_dir != paths.runs_dir / run_id:
        return None, {}
    try:
        row = ledger.get_run(run_id)
        revision, objective = _run_intent_binding(row if isinstance(row, Mapping) else None)
        return _select_arena_pack(
            [Path(ref) for ref in refs], run_dir, str(brief.review_target), group,
            is_link=is_link, intent_revision=revision, effective_objective_sha256=objective,
            live_rubric_sha256=hashlib.sha256(_arena_rubric(brief).encode()).hexdigest(),
        )
    except Exception:
        return None, {}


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
