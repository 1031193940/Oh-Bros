"""Pure projections of the current brief and the last epoch's host evidence."""

from __future__ import annotations

import re
import sys
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from typing import Any

from oh_bros.contracts import FileDelivery, TaskBrief
from oh_bros.quality.report_parser import _escape_upstream_close, _has_blind_pack, _mask_fenced_blocks, render_worker_prompt
from oh_bros.storage.live_state import redact_sensitive_text

_REWORK = re.compile(r"(?ms)^\[Rework Reason\][^\S\n]*$(.*?)(?=^(?:\[|## |<upstream|=== )|\Z)")
_REWORK_START = "<!-- oh-bros-rework-start -->"
_REWORK_END = "<!-- oh-bros-rework-end -->"
_REWORK_BOUNDARY = re.compile(r"(?m)^(?:\[|## |<upstream|=== )")
_REWORK_MARKED = re.compile(
    rf"(?ms)^\[Rework Reason\][^\S\n]*\r?\n{re.escape(_REWORK_START)}\r?\n"
    rf"(.*?)\r?\n{re.escape(_REWORK_END)}[^\S\n]*(?:\r?\n|$)"
)
_GRADING_TITLES = frozenset({"Effective Grading Checks", "Grading Checks"})
_CALLER_TITLES = frozenset({"1-Hop Reverse Callers", "Indexed 1-Hop References"})
_BASELINE_TITLES = frozenset({"Baseline", "Baseline Excerpts"})
_MANDATORY_PACK_TITLES = _GRADING_TITLES | frozenset({"L1 Compact Skeletons"})
_NOTICE_KINDS = ("outline", "omitted", "unavailable", "ranges")
_NOTICE_PREFIX = "Partial/omitted files (use Read/Grep for exact code): "
_CHECK = re.compile(r"(?m)^- `([^\r\n`]+)` \(([^)\r\n]*)\): `.*`(?=\r?$)")
_TRUNCATED = "\n...[truncated]"


def replace_rework_reason_block(extra_instructions: str, rework_reason: str) -> str:
    cleaned = _REWORK.sub("", _REWORK_MARKED.sub("", extra_instructions)).strip()
    reason = rework_reason.strip()
    if _REWORK_BOUNDARY.search(reason) or _REWORK_END in reason or _REWORK_START in reason:
        safe_reason = reason.replace("<!-- oh-bros-rework-", "&lt;!-- oh-bros-rework-")
        reason = f"{_REWORK_START}\n{safe_reason}\n{_REWORK_END}"
    return f"{cleaned}\n\n[Rework Reason]\n{reason}".strip() if reason else cleaned


def _pack_sections(markdown: str) -> Iterator[tuple[str, str]]:
    """Use offsets in the masked copy so headings in embedded files are inert."""
    title, start = "", 0
    for heading in re.finditer(r"(?m)^### ([^\r\n]+)", _mask_fenced_blocks(markdown)):
        yield title, markdown[start:heading.start()]
        title, start = heading[1].strip(), heading.start()
    yield title, markdown[start:]


def deduplicate_context_pack_checks(context_pack_markdown: str, ac_ids: Collection[str]) -> str:
    if not context_pack_markdown or not ac_ids:
        return context_pack_markdown

    def replace(match: re.Match[str]) -> str:
        if match[1] not in ac_ids:
            return match[0]
        return f"- `{match[1]}` ({match[2]}): (see Acceptance Criteria above)"

    return "".join(
        _CHECK.sub(replace, body) if title in _GRADING_TITLES else body
        for title, body in _pack_sections(context_pack_markdown)
    )


def format_delivery_notice(deliveries: Sequence[FileDelivery], max_path_bytes: int = 256) -> str:
    def display(path: str) -> str:
        raw = path.encode()
        return path if len(raw) <= max_path_bytes else raw[:max(0, max_path_bytes)].decode(errors="ignore") + "..."

    groups = []
    for kind in _NOTICE_KINDS:
        paths = [item.path for item in deliveries if item.representation == kind
                 and (kind != "ranges" or (item.reason == "v5_targeted_range" and item.path.strip()))]
        if paths:
            more = f" +{len(paths) - 16} more" if len(paths) > 16 else ""
            groups.append(f"{kind}=[{', '.join(map(display, paths[:16]))}]{more}")
    return _NOTICE_PREFIX + "; ".join(groups) if groups else ""


def worst_case_delivery_notice_bytes(max_path_bytes: int = 256) -> int:
    """Allow for every ellipsis and the largest possible sequence length."""
    group_bytes = 16 * (max(0, max_path_bytes) + 3) + 15 * len(", ")
    framing = "; ".join(f"{kind}=[] +{sys.maxsize} more" for kind in _NOTICE_KINDS)
    return len((_NOTICE_PREFIX + framing).encode()) + len(_NOTICE_KINDS) * group_bytes


def compute_mandatory_budget_bound(
    *,
    control_bytes: int,
    goal_intent_ac_bytes: int,
    mandatory_skeleton_bytes: int,
    framing_bytes: int = 512,
    max_path_bytes: int = 256,
    max_guidance_bytes: int = 1024,
) -> int:
    """Complete mandatory byte bound $M^*$ ensuring optional block budget $P = \\max(0, B - M^*)$ converges."""
    return (
        max(0, int(control_bytes))
        + max(0, int(goal_intent_ac_bytes))
        + max(0, int(mandatory_skeleton_bytes))
        + max(0, int(framing_bytes))
        + worst_case_delivery_notice_bytes(max_path_bytes=max_path_bytes)
        + max(0, int(max_guidance_bytes))
    )


def _safe(value: object) -> str:
    return _escape_upstream_close(redact_sensitive_text(str(value if value is not None else "").strip()))


def _safe_line(value: object) -> str:
    return " ".join(_safe(value).splitlines())


def _claimed_lines(claimed: Mapping[str, Any]) -> list[str]:
    if claimed.get("parse_mode") == "raw_fallback":
        return ["report_unparsed"]
    lines = []
    for key, label in (("open_questions", "Open Questions"), ("findings", "Findings")):
        for item in (claimed.get(key) or [])[:6]:
            if isinstance(item, Mapping):
                item = f"{item.get('location', '')} {item.get('detail', '')}"
            lines.append(f"[claimed] {label}: " + _safe_line(item))
    return lines


def render_epoch_card(
    *, task_id: str, attempt: int, epoch_id: int, intent_revision: int = 0, access: str = "read_only",
    write_scope: Sequence[str] = (), goal: str = "", frozen_ac_ids: Sequence[str] = (),
    observed: Mapping[str, Any] | None = None, claimed: Mapping[str, Any] | None = None,
    workspace_action: str = "new_clean", workspace_reused: bool = False, feedback: str = "",
    rework_reason: str = "", diff_excerpt: str = "", max_chars: int = 4000,
    superseded_amendments: Sequence[Mapping[str, Any] | str] = (),
) -> str:
    observed = observed or {}
    digest = sha256(goal.encode()).hexdigest()[:16]
    task, access, action = _safe_line(task_id), _safe_line(access), _safe_line(workspace_action)
    warning = "\nWorkspace contains uncommitted edits; do NOT run git reset, git checkout, or git stash." if workspace_reused else ""
    # Reserve both ends, then prioritize frozen IDs and scope over the preview.
    goal_label = f"\nGoal (preview-only) goal_sha256={digest}: "
    frozen_label = "\n### 2. Frozen AC IDs\n"
    width = max(0, max_chars)
    while True:
        metadata = (
            f"### 1. Metadata\ntask_id={task[:width]} attempt={attempt} epoch_id={epoch_id} "
            f"intent_revision={intent_revision} access={access[:width]} write_scope="
        )
        workspace = (
            f"\n### 5. Workspace\nworkspace_action={action[:width]} workspace_reused={workspace_reused}{warning}"
        )
        spare = max_chars - len(metadata + goal_label + frozen_label + workspace + _TRUNCATED)
        if spare >= 0 or not width:
            break
        width //= 2
    frozen = _safe_line(", ".join(frozen_ac_ids))[:max(0, spare)]
    scope = _safe_line(", ".join(write_scope))[:max(0, spare - len(frozen))]
    preview = _safe_line(goal)[:max(0, min(800, spare - len(frozen) - len(scope)))]
    head = metadata + scope + goal_label + preview + frozen_label + frozen
    room = max_chars - len(head) - len(workspace)

    checks = observed.get("checks") or []
    failures = [check for check in checks if not check.get("passed")]
    marked_matches = list(_REWORK_MARKED.finditer(rework_reason))
    marked_spans = [match.span() for match in marked_matches]
    legacy_matches = (
        match for match in _REWORK.finditer(rework_reason)
        if not any(match.start() < end and start < match.end() for start, end in marked_spans)
    )
    latest = max([*marked_matches, *legacy_matches], key=lambda match: match.end(), default=None)
    state = [
        "\n### 3. Previous Epoch Observed State",
        "failure_kind=" + _safe_line(observed.get("failure_kind")),
        "failure_detail=" + _safe_line(observed.get("failure_detail")),
        f"passed={len(checks) - len(failures)} failed={len(failures)}",
        *(f"{_safe_line(check.get('id'))}: FAIL (exit={_safe_line(check.get('exit_code'))})" for check in failures),
        "diff_files=" + _safe_line(", ".join(observed.get("diff_files") or [])),
        "rework_reason=" + _safe_line(latest[1] if latest else rework_reason),
    ]
    if superseded_amendments:
        retired = []
        for item in superseded_amendments[:6]:
            if isinstance(item, Mapping):
                item = f"v{item.get('rev', '?')}: {item.get('text', '')}"
            retired.append(_safe_line(item)[:160])
        state.append("superseded_amendments=" + " | ".join(retired))
    state.append("feedback=" + _safe_line(feedback)[:400])
    before = "\n".join(state)
    after = "\n".join(["\n### 4. Open Questions / Findings [claimed]", *_claimed_lines(claimed or {})])
    evidence = "\n### 6. Evidence pointers\nhost/audit-only (do not assume readable inside worker sandbox)"
    for key in ("report_artifact_ref", "diff_artifact_ref", "diff_sha256"):
        evidence += f"\n{key}={_safe_line(observed.get(key))}"
    available = room - len(before) - len(after) - len(evidence)
    if available >= 0:
        label = "\ndiff_excerpt=\n"
        if diff_excerpt and available > len(label):
            raw_excerpt = _safe(diff_excerpt)[:2400]
            quoted = "\n".join(f"| {line}" for line in raw_excerpt.splitlines())
            before += label + quoted[:available - len(label)]
        return head + before + after + workspace + evidence

    middle = before + after
    limit = max(0, room - len(_TRUNCATED))
    if len(middle) <= limit:
        return head + middle + workspace + evidence[:limit - len(middle)].rpartition("\n")[0] + _TRUNCATED
    clipped = middle[:limit].rpartition("\n")[0]
    return (head + clipped + workspace + _TRUNCATED)[:max(0, max_chars)]


@dataclass(frozen=True)
class ComposedPrompt:
    prompt_text: str
    utf8_bytes: int
    prompt_mode: str
    dropped_sections: tuple[str, ...] = ()
    mandatory_overflow: bool = False
    overflow_bytes: int = 0
    deliveries: tuple[FileDelivery, ...] = ()


def compose_worker_prompt(
    brief: TaskBrief, *, task_id: str, attempt: int, workspace_dir: str, feedback: str = "",
    context_pack_markdown: str = "", budget_guidance: str = "", deliveries: Sequence[FileDelivery] = (),
    epoch_card: str = "", active_amendments: Sequence[Mapping[str, Any]] = (), intent_revision: int = 0,
    max_utf8_bytes: int | None = None, prompt_mode: str = "fresh_full",
    pack_has_ac_catalog: bool | None = None,
    renderer: Callable[..., str] = render_worker_prompt,
) -> ComposedPrompt:
    blind = prompt_mode == "blind_review" or _has_blind_pack(brief)
    pack = context_pack_markdown
    if not blind:
        pack = deduplicate_context_pack_checks(pack, {ac.id for ac in brief.acceptance_criteria if ac.id and ac.check})
    projected = tuple(deliveries)
    dropped: list[str] = []

    def render() -> str:
        return renderer(
            brief, task_id=task_id, attempt=attempt, workspace_dir=workspace_dir, feedback=feedback,
            context_pack_markdown=pack, budget_guidance=budget_guidance, delivery_notice=format_delivery_notice(projected),
            epoch_card=epoch_card, active_amendments=active_amendments, intent_revision=intent_revision,
            pack_has_ac_catalog=pack_has_ac_catalog,
        )

    text = render()
    size = len(text.encode())
    for section in ("reverse_callers", "background", "baseline", "file_bodies"):
        if max_utf8_bytes is None or size <= max_utf8_bytes:
            break
        if section == "background":
            if blind or not brief.background.strip():
                continue
            brief = brief.model_copy(update={"background": ""})
        else:
            if section == "file_bodies":
                reduced = "".join(body for title, body in _pack_sections(pack) if title in _MANDATORY_PACK_TITLES)
            else:
                titles = _CALLER_TITLES if section == "reverse_callers" else _BASELINE_TITLES
                reduced = "".join(body for title, body in _pack_sections(pack) if title not in titles)
            if reduced.strip() == pack.strip():
                continue
            pack = reduced
            if section == "file_bodies":
                outlines = {
                    match[1] for title, body in _pack_sections(pack) if title == "L1 Compact Skeletons"
                    for match in re.finditer(r"(?m)^#### `([^\r\n]+)` \(L1 skeleton\)\r?$", _mask_fenced_blocks(body))
                }
                projected = tuple(
                    item.model_copy(update={
                        "representation": "outline" if item.path in outlines else "omitted",
                        "rendered_bytes": 0, "reason": "prompt_budget_trimmed",
                    }) if item.representation in ("full", "ranges", "outline") else item
                    for item in projected
                )
        dropped.append(section)
        text = render()
        size = len(text.encode())
    overflow = max(0, size - max_utf8_bytes) if max_utf8_bytes is not None else 0
    return ComposedPrompt(text, size, prompt_mode, tuple(dropped), overflow > 0, overflow, projected)
