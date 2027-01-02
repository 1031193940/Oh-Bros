"""Blind-pack metadata, sanitization and stateless delta rendering."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import tempfile
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Generic, Literal, NotRequired, TypeVar, TypedDict

from oh_bros.check_rules import _reject_duplicate_json_keys as _reject_duplicate_json_keys
from oh_bros.contracts import AcceptanceCriterion, TaskBrief, TaskRole, validate_replay_paths
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.workspace.isolation import is_reparse_or_symlink

# Sanitize any accidental author/model fingerprints in commit headers or diff headers
_REDACT_PATTERNS = [
    re.compile(r"(?i)\b(?:cursor[-_ ]?agent[\w.-]*|grok[-_ ]?build[\w.-]*|grok[- ]?(?:\d|code)[\w.-]*|composer-\d[\w.-]*|xai)\b"),
    re.compile(r"(?i)\b(?:kimi[- ]?code(?:/[\w.-]+)?|kimi[- ]?(?:for-coding|k[23])[\w.-]*|k3\.1[- ]?pro(?:-highspeed)?|moonshot)\b"),
    re.compile(r"(?i)\b(claude[- ]?code|claude[- ]?opus[^\s]*|claude[- ]?sonnet[^\s]*|codex|gpt-6[^\s]*|"
               r"deepseek[- ]?harness|antigravity|agy|gemini[- ]?\d[\w.-]*)\b"),
    re.compile(r"(?i)\b(?:oh[- ]?my[- ]?pi|omp[- ]?glm|zhipu(?:ai)?(?:[- ]?coding[- ]?plan)?|z\.ai|glm[- ]?[45](?:\.\d+)?(?:[- ]?(?:flashx?|turbo|air|highspeed|v))?)\b"),
    re.compile(r"(?i)(?<![^\r\n])(?:Author|Co-Authored-By):[^\r\n]*"),
    re.compile(r"(?i)(?<![^\r\n])(?:Agent|Model|Family|Implementer|Generated[- ]By|Claimed[- ]Summary)[ \t]*:[^\r\n]*"),
]

_SECRET_REDACTIONS: list[tuple[re.Pattern[str], str]] = [
    (
        re.compile(
            r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
            re.DOTALL,
        ),
        "[REDACTED_SECRET]",
    ),
    (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), "[REDACTED_SECRET]"),
    (re.compile(r"\bgh[pousr]_[A-Za-z0-9_]{20,}\b"), "[REDACTED_SECRET]"),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{16,}\b"), "[REDACTED_SECRET]"),
    (re.compile(r"\bBearer\s+[A-Za-z0-9._-]{16,}\b"), "Bearer [REDACTED_SECRET]"),
]
_SECRET_ASSIGNMENT_RE = re.compile(
    r"(?i)\b((?:[a-z0-9]+_)*(?:password|secret|api[_-]?key|private[_-]?key|token))\b"
    r"(\s*(?::\s*[A-Za-z_][\w\[\], |.]*\s*)?[:=]\s*)"
    r"(?P<value>"
    r"\"(?:[^\"\\\n]|\\.){4,}\""
    r"|'(?:[^'\\\n]|\\.){4,}'"
    r")"
)
# Dict/JSON literals: `{"password": "fixture-value-1234"}`, `{'api_key': '...'}`, etc.
# Double- and single-quoted values are matched separately: a `'` inside `"..."` (and vice versa)
# is a perfectly valid value character and must never break redaction.
_SECRET_QUOTED_KEY_RE = re.compile(
    r"(?i)(?P<key>(?P<key_quote>['\"])(?:[a-z0-9]+_)*"
    r"(?:password|secret|api[_-]?key|private[_-]?key|token)(?P=key_quote))"
    r"(?P<sep>\s*[:=]\s*)"
    r"(?P<value>"
    r"\"(?:[^\"\\\n]|\\.)*\""
    r"|'(?:[^'\\\n]|\\.)*'"
    r")"
)


def _redact_secret_assignment(match: re.Match[str]) -> str:
    quote = match.group("value")[:1]
    return f"{match.group(1)}{match.group(2)}{quote}[REDACTED_SECRET]{quote}"


def _redact_quoted_secret(match: re.Match[str]) -> str:
    quote = match.group("value")[:1]
    return f"{match.group('key')}{match.group('sep')}{quote}[REDACTED_SECRET]{quote}"


def _redact_secrets(text: str) -> str:
    out = text
    for pat, replacement in _SECRET_REDACTIONS:
        out = pat.sub(replacement, out)
    out = _SECRET_ASSIGNMENT_RE.sub(_redact_secret_assignment, out)
    return _SECRET_QUOTED_KEY_RE.sub(_redact_quoted_secret, out)


def _sanitize_text(text: str) -> str:
    # An author line can contain the opening delimiter of a multiline key.
    out = _redact_secrets(text)
    for pat in _REDACT_PATTERNS:
        out = pat.sub("[REDACTED_AUTHOR]", out)
    return out


def sanitize_blind_review_text(text: str) -> str:
    return _sanitize_text(text)


# Spec-only redaction: task ids / review-round traces are internal identity and must never reach a
# blind reviewer. Deliberately NOT applied to code diffs (identifiers/comments stay byte-exact).
_SPEC_TASK_ID_RE = re.compile(r"\bt-[0-9a-f]{10}\b")
_SPEC_ROUND_RE = re.compile(
    r"(?i)\b(?:round\s*\d+|r[1-9]\d*\s*(?:review|fix|re-?review|blind|audit)|第\s*\d+\s*轮)\b"
)


def _sanitize_spec_text(text: str) -> str:
    """Author/secret sanitization plus task-id and review-round scrubbing for spec prose."""
    out = _SPEC_TASK_ID_RE.sub("[REDACTED_TASK]", _sanitize_text(text))
    return _SPEC_ROUND_RE.sub("[REDACTED_ROUND]", out)


_TRUNCATED_MARKER = "... [truncated]"


def _compact_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def has_delta_pack(refs: Sequence[str]) -> bool:
    return any(Path(ref).name.startswith("blind-delta-") for ref in refs if isinstance(ref, str))


def build_delta_rereview_pack(
    *,
    prior_findings: Sequence[str],
    delta_diff: str,
    cumulative_hunks: str | None,
    regression_proof: str,
    max_chars: int = 64_000,
    run_id: str = "",
    review_target: str = "",
    diff_sha256: str = "",
    spec_digest: str = "",
    contract_spec_digest: str = "",
    integration_state_id: str = "",
    truncated: bool = False,
    target_diff_files: Sequence[str] = (),
    omitted_files: Sequence[str] = (),
    p0_p1_omitted_files: Sequence[str] = (),
    approved_checks: Mapping[str, str] | None = None,
    approved_check_specs: Mapping[str, Mapping[str, Any]] | None = None,
    contract_sha256: str = "",
    threat_model: str = "",
    out_of_scope_assumptions: Sequence[str] = (),
    accepted_risks: Sequence[str] = (),
) -> str:
    """Build a self-contained, author-sanitized stateless delta re-review pack."""
    return _render_delta_rereview_pack(
        prior_findings=prior_findings, sanitized_delta=_sanitize_text(delta_diff.strip()),
        cumulative_hunks=cumulative_hunks, regression_proof=regression_proof, max_chars=max_chars,
        run_id=run_id, review_target=review_target, diff_sha256=diff_sha256, spec_digest=spec_digest,
        contract_spec_digest=contract_spec_digest, integration_state_id=integration_state_id,
        truncated=truncated, target_diff_files=target_diff_files, omitted_files=omitted_files,
        p0_p1_omitted_files=p0_p1_omitted_files, approved_checks=approved_checks,
        approved_check_specs=approved_check_specs, contract_sha256=contract_sha256, threat_model=threat_model,
        out_of_scope_assumptions=out_of_scope_assumptions, accepted_risks=accepted_risks,
    )


def _render_delta_rereview_pack(
    *, prior_findings: Sequence[str], sanitized_delta: str, cumulative_hunks: str | None, regression_proof: str,
    max_chars: int, run_id: str, review_target: str, diff_sha256: str, spec_digest: str, contract_spec_digest: str,
    integration_state_id: str, truncated: bool, target_diff_files: Sequence[str], omitted_files: Sequence[str],
    p0_p1_omitted_files: Sequence[str], approved_checks: Mapping[str, str] | None,
    approved_check_specs: Mapping[str, Mapping[str, Any]] | None, contract_sha256: str, threat_model: str,
    out_of_scope_assumptions: Sequence[str], accepted_risks: Sequence[str],
) -> str:
    """Keep validated path tokens intact when assembling already sanitized Git patches."""
    findings_body = "\n".join(f"- {finding}" for finding in prior_findings) or "- *(none)*"
    findings_text = _sanitize_text(findings_body)
    proof_text = _sanitize_text(regression_proof.strip()) or "(no regression proof supplied)"
    delta_text = _redact_secrets(sanitized_delta.strip()) or "(empty delta)"

    has_metadata = bool(
        review_target
        or diff_sha256
        or spec_digest
        or contract_spec_digest
        or integration_state_id
        or contract_sha256
        or approved_checks is not None
        or approved_check_specs is not None
        or truncated
        or target_diff_files
        or omitted_files
        or p0_p1_omitted_files
    )
    metadata_lines: list[str] = []
    if has_metadata:
        metadata_lines = [
            f"review_target: {review_target}",
            f"diff_sha256: {diff_sha256}",
            f"spec_digest: {spec_digest}",
            f"contract_spec_digest: {contract_spec_digest}",
            f"integration_state_id: {integration_state_id}",
            f"truncated: {_compact_json(bool(truncated))}",
            f"omitted_files: {_compact_json(list(omitted_files))}",
            f"target_diff_files: {_compact_json(list(target_diff_files))}",
            f"p0_p1_omitted_files: {_compact_json(list(p0_p1_omitted_files))}",
            f"approved_checks: {_compact_json(dict(approved_checks or {}))}",
            f"approved_check_specs: {_compact_json(dict(approved_check_specs or {}))}",
            f"contract_sha256: {contract_sha256}",
        ]

    threat_lines: list[str] = []
    if threat_model.strip():
        threat_lines.append(_sanitize_text(threat_model.strip()))
    if out_of_scope_assumptions:
        threat_lines.append("Out-of-scope assumptions:")
        threat_lines.extend(
            f"- {_sanitize_text(str(item).strip())}" for item in out_of_scope_assumptions
        )
    if accepted_risks:
        threat_lines.append("Accepted risks:")
        threat_lines.extend(f"- {_sanitize_text(str(item).strip())}" for item in accepted_risks)
    threat_section: list[str] = []
    if threat_lines:
        threat_section = [
            "## Threat Model & Accepted Risk Scope",
            "",
            "Scope notes below never exempt a real high/blocker finding in the delta.",
            "",
            *threat_lines,
            "",
        ]

    essential = "\n".join([
        "# Delta Re-Review Pack (fresh stateless session)",
        *metadata_lines,
        "",
        "## Prior Findings",
        findings_text,
        "",
        "## Red-to-Green Regression Proof",
        proof_text,
        "",
        *threat_section,
        "## Delta Diff",
        "```diff",
        delta_text,
        "```",
        "",
    ])
    cum_prefix = "## Cumulative Hunks (`base..HEAD`)\n```diff\n"
    cum_suffix = "\n```\n"
    limit = max(0, int(max_chars))
    if cumulative_hunks is None:
        if len(essential) <= limit:
            return essential
        marker = "\n" + _TRUNCATED_MARKER
        return essential[:max(0, limit - len(marker))] + marker[:limit]
    cumulative_text = _sanitize_text(cumulative_hunks.strip()) or "(empty cumulative diff)"
    full = f"{essential}\n{cum_prefix}{cumulative_text}{cum_suffix}"
    if len(full) <= limit:
        return full
    if limit == 0:
        return ""

    header_plus_essential = f"{essential}\n{cum_prefix}"
    avail_cum = limit - len(header_plus_essential) - len(cum_suffix)
    if avail_cum >= len(_TRUNCATED_MARKER):
        if avail_cum > len(_TRUNCATED_MARKER) + 1:
            keep = avail_cum - len(_TRUNCATED_MARKER) - 1
            clipped = cumulative_text[:keep].rstrip("\n")
            body = f"{clipped}\n{_TRUNCATED_MARKER}" if clipped else _TRUNCATED_MARKER
        else:
            body = _TRUNCATED_MARKER
        return f"{header_plus_essential}{body}{cum_suffix}"

    compact_cum = f"\n## Cumulative Hunks (`base..HEAD`)\n{_TRUNCATED_MARKER}"
    if len(essential) + len(compact_cum) <= limit:
        return essential + compact_cum
    if len(essential) + 1 + len(_TRUNCATED_MARKER) <= limit:
        return f"{essential}\n{_TRUNCATED_MARKER}"

    if limit > len(_TRUNCATED_MARKER) + 1:
        keep = limit - len(_TRUNCATED_MARKER) - 1
        return essential[:keep].rstrip("\n") + "\n" + _TRUNCATED_MARKER
    if limit >= len(_TRUNCATED_MARKER):
        return _TRUNCATED_MARKER[:limit]
    return essential[:limit]




# UTF-8 bytes reserved for the full AC body in an inline-only review.
AC_INLINE_BYTES = 64_000


_CHECK_MODES = frozenset({"must_pass", "red_to_green", "expect_red", "no_regression"})
_CHECK_KINDS = frozenset({"behavioral", "static"})
_AC_CHECK_MAP_KEY_RE = re.compile(r"^AC-[0-9]{4,}$")
_CRITERION_SEGMENT = r"[A-Za-z0-9_][A-Za-z0-9._-]*"
_SAFE_CRITERION_ID_RE = re.compile(rf"^{_CRITERION_SEGMENT}(?:[:/]{_CRITERION_SEGMENT})*$")


class ApprovedCheckSpec(TypedDict):
    cmd: str
    mode: str
    kind: str
    replay_paths: NotRequired[list[str]]


T = TypeVar("T")


@dataclass(frozen=True)
class ParsedField(Generic[T]):
    state: Literal["absent", "valid", "invalid"]
    value: T | None = None


def _loads_json_strict(raw: str) -> Any:
    try:
        return json.loads(raw, object_pairs_hook=_reject_duplicate_json_keys)
    except (TypeError, ValueError, RecursionError) as exc:
        raise ValueError("invalid JSON") from exc


def _decode_json_field(raw: Any) -> Any:
    if isinstance(raw, str):
        return _loads_json_strict(raw)
    return raw


def _parse_check_mode(value: Any) -> str | None:
    if value is None:
        return ""
    if not isinstance(value, str):
        return None
    mode = value.strip()
    if not mode:
        return ""
    return mode if mode in _CHECK_MODES else None


def _parse_check_kind(value: Any) -> str | None:
    if value is None:
        return ""
    if not isinstance(value, str):
        return None
    kind = value.strip()
    if not kind:
        return ""
    return kind if kind in _CHECK_KINDS else None


def parse_approved_check_specs_state(
    review_meta: Mapping[str, str],
) -> ParsedField[dict[str, ApprovedCheckSpec]]:
    if review_meta.get("approved_check_specs_truncated") == "true":
        return ParsedField("invalid")
    if "approved_check_specs" not in review_meta:
        return ParsedField("absent")
    raw: Any = review_meta.get("approved_check_specs")
    try:
        decoded = _decode_json_field(raw)
    except ValueError:
        return ParsedField("invalid")
    if not isinstance(decoded, Mapping):
        return ParsedField("invalid")
    out: dict[str, ApprovedCheckSpec] = {}
    for raw_key, raw_spec in decoded.items():
        if not isinstance(raw_key, str):
            return ParsedField("invalid")
        criterion_id = raw_key.strip()
        if not criterion_id or criterion_id in out:
            return ParsedField("invalid")
        if not isinstance(raw_spec, Mapping):
            return ParsedField("invalid")
        cmd = raw_spec.get("cmd")
        if not isinstance(cmd, str) or not cmd.strip():
            return ParsedField("invalid")
        mode = _parse_check_mode(raw_spec.get("mode"))
        if mode is None:
            return ParsedField("invalid")
        kind = _parse_check_kind(raw_spec.get("kind"))
        if kind is None:
            return ParsedField("invalid")
        entry: ApprovedCheckSpec = {"cmd": cmd.strip(), "mode": mode, "kind": kind}
        if "replay_paths" in raw_spec:
            raw_paths = raw_spec["replay_paths"]
            if not isinstance(raw_paths, list) or not raw_paths:
                return ParsedField("invalid")
            try:
                entry["replay_paths"] = validate_replay_paths(raw_paths)
            except ValueError:
                return ParsedField("invalid")
        out[criterion_id] = entry
    return ParsedField("valid", out)


def parse_approved_checks_state(review_meta: Mapping[str, str]) -> ParsedField[dict[str, str]]:
    if review_meta.get("approved_checks_truncated") == "true":
        return ParsedField("invalid")
    if "approved_checks" not in review_meta:
        return ParsedField("absent")
    raw: Any = review_meta.get("approved_checks")
    try:
        decoded = _decode_json_field(raw)
    except ValueError:
        return ParsedField("invalid")
    if not isinstance(decoded, Mapping):
        return ParsedField("invalid")
    out: dict[str, str] = {}
    for raw_key, raw_value in decoded.items():
        if not isinstance(raw_key, str) or not isinstance(raw_value, str):
            return ParsedField("invalid")
        criterion_id = raw_key.strip()
        cmd = raw_value.strip()
        if not criterion_id or not cmd or criterion_id in out:
            return ParsedField("invalid")
        out[criterion_id] = cmd
    return ParsedField("valid", out)


def parse_ac_catalog_state(review_meta: Mapping[str, str]) -> ParsedField[list[dict[str, Any]]]:
    if review_meta.get("ac_catalog_truncated") == "true":
        return ParsedField("invalid")
    if "ac_catalog" not in review_meta:
        return ParsedField("absent")
    raw: Any = review_meta.get("ac_catalog")
    try:
        decoded = _decode_json_field(raw)
    except ValueError:
        return ParsedField("invalid")
    if not isinstance(decoded, list):
        return ParsedField("invalid")
    out: list[dict[str, Any]] = []
    for index, entry in enumerate(decoded):
        if not isinstance(entry, Mapping) or set(entry.keys()) != {"id", "bytes"}:
            return ParsedField("invalid")
        expected_id = f"AC-{index + 1:04d}"
        if entry.get("id") != expected_id:
            return ParsedField("invalid")
        size = entry.get("bytes")
        if type(size) is not int or size <= 0:
            return ParsedField("invalid")
        out.append({"id": expected_id, "bytes": size})
    return ParsedField("valid", out)


def parse_ac_check_map_state(
    review_meta: Mapping[str, str],
    *,
    valid_ac_ids: set[str] | None = None,
) -> ParsedField[dict[str, list[str]]]:
    if review_meta.get("ac_check_map_truncated") == "true":
        return ParsedField("invalid")
    if "ac_check_map" not in review_meta:
        return ParsedField("absent")
    raw: Any = review_meta.get("ac_check_map")
    try:
        decoded = _decode_json_field(raw)
    except ValueError:
        return ParsedField("invalid")
    if not isinstance(decoded, Mapping):
        return ParsedField("invalid")
    out: dict[str, list[str]] = {}
    for raw_key, raw_value in decoded.items():
        if not isinstance(raw_key, str):
            return ParsedField("invalid")
        criterion_id = raw_key.strip()
        if not criterion_id or criterion_id in out:
            return ParsedField("invalid")
        if not _AC_CHECK_MAP_KEY_RE.fullmatch(criterion_id):
            return ParsedField("invalid")
        if valid_ac_ids is not None and criterion_id not in valid_ac_ids:
            return ParsedField("invalid")
        if not isinstance(raw_value, list):
            return ParsedField("invalid")
        checks: list[str] = []
        for item in raw_value:
            if not isinstance(item, str):
                return ParsedField("invalid")
            check_id = item.strip()
            if not check_id:
                return ParsedField("invalid")
            checks.append(check_id)
        if checks != sorted(checks) or len(checks) != len(set(checks)):
            return ParsedField("invalid")
        out[criterion_id] = checks
    if valid_ac_ids is not None and set(out.keys()) != valid_ac_ids:
        return ParsedField("invalid")
    return ParsedField("valid", out)


def blinded_criteria_with_source(
    pairs: Sequence[tuple[str, TaskBrief]],
) -> tuple[list[str], list[dict[str, Any]], dict[str, list[tuple[str, AcceptanceCriterion]]]]:
    rows: list[str] = []
    catalog: list[dict[str, Any]] = []
    sources: dict[str, list[tuple[str, AcceptanceCriterion]]] = {}
    seen: dict[tuple[str, str, str], str] = {}
    for task_id, brief in pairs:
        for ac in brief.acceptance_criteria:
            key = (ac.id, ac.text, ac.check or "")
            blind_id = seen.get(key)
            if blind_id is None:
                blind_id = f"AC-{len(rows) + 1:04d}"
                seen[key] = blind_id
                row = f"- **{blind_id}**: {_sanitize_spec_text(ac.text)}"
                if ac.check:
                    row += f" (\x60{_sanitize_spec_text(ac.check)}\x60)"
                rows.append(row)
                catalog.append({"id": blind_id, "bytes": len(row.encode("utf-8"))})
                sources[blind_id] = []
            sources[blind_id].append((task_id, ac))
    return rows, catalog, sources


def blinded_criteria(briefs: Sequence[TaskBrief]) -> tuple[list[str], list[dict[str, Any]]]:
    rows, catalog, _sources = blinded_criteria_with_source([("", brief) for brief in briefs])
    return rows, catalog


def pack_ac_catalog_flag(review_meta: Mapping[str, str]) -> bool | None:
    parsed = parse_ac_catalog_state(review_meta)
    if parsed.state != "valid" or parsed.value is None:
        return None
    return bool(parsed.value)


def is_safe_criterion_id(value: str) -> bool:
    if not isinstance(value, str) or not value or len(value) > 128:
        return False
    if "\\" in value or ".." in value:
        return False
    return _SAFE_CRITERION_ID_RE.fullmatch(value) is not None


def review_declarative_criteria(
    brief: TaskBrief,
    *,
    pack_has_ac_catalog: bool | None,
) -> list[AcceptanceCriterion]:
    if (
        brief.role != TaskRole.VERIFY_REVIEW
        or brief.review_target != "workspace_diff"
        or pack_has_ac_catalog is not False
    ):
        return []
    executable_ids = {
        ac.id.strip()
        for ac in brief.acceptance_criteria
        if (ac.check or "").strip() and ac.id.strip()
    }
    out: list[AcceptanceCriterion] = []
    seen: set[str] = set()
    for ac in brief.acceptance_criteria:
        criterion_id = ac.id.strip()
        if not criterion_id or criterion_id in seen or criterion_id in executable_ids:
            continue
        if (ac.check or "").strip():
            continue
        if not ac.text.strip():
            continue
        if not is_safe_criterion_id(criterion_id):
            continue
        seen.add(criterion_id)
        out.append(ac)
    return out


def ac_sidecar_path(pack: Path) -> Path:
    return pack.with_suffix(".ac.md")


def ac_metadata(run_id: str, state: str | None, spec: str, rows: list[str],
                catalog: list[dict[str, Any]], truncated: bool) -> dict[str, Any]:
    return {"run_id": run_id, "integration_state_id": state or "", "spec_digest": spec,
            "spec_truncated": truncated, "ac_catalog": catalog,
            "ac_delivery_digest": hashlib.sha256("\n".join(rows).encode()).hexdigest()}


def write_ac_sidecar(pack: Path, metadata: dict[str, Any], rows: list[str]) -> None:
    path = ac_sidecar_path(pack)
    content = json.dumps(metadata, ensure_ascii=False, separators=(",", ":")) + "\n\n" + "\n".join(rows)
    if path.exists():
        if is_reparse_or_symlink(path) or path.read_bytes() != content.encode():
            raise ValueError("Conflicting full acceptance criteria sidecar")
        return
    try:
        write_text_atomic(path, content)
    except PermissionError:
        # Another builder may have already published the identical read-only sidecar.
        if is_reparse_or_symlink(path) or path.read_bytes() != content.encode():
            raise
    path.chmod(stat.S_IREAD | stat.S_IRGRP | stat.S_IROTH)


def _inline_ac_bytes(pack: Path, meta: Mapping[str, str], run_id: str, size: int) -> bytes | None:
    if is_reparse_or_symlink(pack) or not stat.S_ISREG(pack.lstat().st_mode):
        return None
    header, sep, content = pack.read_bytes().partition(b"\n\n")
    fields = header.split(b"\n")
    if not sep or any(f"{key}: {meta[key]}".encode() not in fields for key in
                      ("spec_truncated", "spec_digest", "integration_state_id")):
        return None
    marker = b"\n## Acceptance Criteria\n"
    if fields[0] == b"# Delta Re-Review Pack (fresh stateless session)":
        if f"run_id: {run_id}".encode() not in fields:
            return None
        if not size:
            return b"" if marker not in content else None
        # The delta renderer appends the AC section after the diff.
        start = len(content) - size - 1
        if start < len(marker) or not content.endswith(marker, 0, start) or not content.endswith(b"\n"):
            return None
        return content[start:-1]
    if fields[0] != f"# Blind Review Pack (`run={run_id}`, `target={meta['review_target']}`)".encode():
        return None
    _, sep, section = content.partition(marker)
    if not sep:
        return None
    if not size:
        return b"" if section.startswith(b"- *(none specified)*\n\n## Non-Goals\n") else None
    return section[:size] if section[size:].startswith(b"\n\n## Non-Goals\n") else None


def verified_ac_body(pack: Path, meta: Mapping[str, str], *, run_id: str) -> str | None:
    """Verify the bound AC section and each catalog entry byte-for-byte."""
    path = ac_sidecar_path(pack)
    try:
        catalog = json.loads(meta["ac_catalog"])
        if not isinstance(catalog, list) or is_reparse_or_symlink(path):
            return None
        if meta["spec_truncated"] == "false" and not path.exists():
            size = max(0, len(catalog) - 1) + sum(entry["bytes"] for entry in catalog)
            data = _inline_ac_bytes(pack, meta, run_id, size)
            if data is None:
                return None
        else:
            if not stat.S_ISREG(path.lstat().st_mode):
                return None
            header, sep, data = path.read_bytes().partition(b"\n\n")
            expected = {"run_id": run_id, "integration_state_id": meta.get("integration_state_id", ""),
                        "spec_digest": meta["spec_digest"], "ac_catalog": catalog,
                        "spec_truncated": meta["spec_truncated"] == "true",
                        "ac_delivery_digest": meta["ac_delivery_digest"]}
            if not sep or json.loads(header) != expected:
                return None
        if hashlib.sha256(data).hexdigest() != meta["ac_delivery_digest"]:
            return None
        pos = 0
        for index, entry in enumerate(catalog):
            blind_id = f"AC-{index + 1:04d}"
            if not isinstance(entry, dict) or entry.get("id") != blind_id or type(entry.get("bytes")) is not int:
                return None
            end = pos + entry["bytes"]
            if end <= pos or end > len(data) or not data[pos:end].startswith(f"- **{blind_id}**: ".encode()):
                return None
            if index < len(catalog) - 1 and data[end:end+1] != b"\n":
                return None
            pos = end + int(index < len(catalog) - 1)
        return data.decode("utf-8") if pos == len(data) else None
    except (KeyError, OSError, ValueError, TypeError, RecursionError):
        return None


def stage_ac_sidecar(work_dir: Path, body: str) -> Path:
    # The file is unique to this attempt; never overwrite a repository file.
    with tempfile.NamedTemporaryFile(dir=work_dir, prefix=".review-ac-", suffix=".md", delete=False) as stream:
        stream.write(body.encode())
    path = Path(stream.name)
    path.chmod(stat.S_IREAD | stat.S_IRGRP | stat.S_IROTH)
    return path


def remove_staged_ac(path: Path) -> None:
    if path.is_file() and not is_reparse_or_symlink(path):
        if os.name == "nt":
            path.chmod(stat.S_IWRITE | stat.S_IREAD)
    path.unlink(missing_ok=True)


def ac_read_confirmed(path: Path, reads: Sequence[str], body: str, *, staged: bool = False) -> bool:
    matched = any(Path(read).is_absolute() and os.path.normcase(os.path.normpath(read)) ==
                  os.path.normcase(os.path.normpath(path)) for read in reads)
    if not matched:
        return False
    try:
        return not staged or (not is_reparse_or_symlink(path) and path.read_bytes() == body.encode())
    except OSError:
        return False


def pack_diff_truncated(meta: Mapping[str, str]) -> bool:
    if str(meta.get("review_target") or "").strip().startswith("competing_group:"):
        return False
    return (meta.get("diff_truncated", "").lower() == "true"
            or (meta.get("truncated", "").lower() == "true" and meta.get("spec_truncated") != "true"))


def pack_arena_truncated(meta: Mapping[str, str]) -> bool:
    return str(meta.get("review_target") or "").strip().startswith("competing_group:") and any(
        meta.get(key, "").lower() == "true" for key in ("truncated", "arena_body_truncated")
    )


def legacy_ac_missing(meta: Mapping[str, str], tasks: Sequence[Mapping[str, Any]], target: str) -> bool:
    """Old packs without a full catalog can only establish delivery for an empty spec."""
    if meta.get("spec_truncated") in ("true", "false"):
        return False
    for task in tasks:
        combined = target in ("integration", "workspace_diff")
        if (combined and task.get("integrated")) or (not combined and task.get("task_id") == target):
            brief = TaskBrief.model_validate_json(task["brief_json"])
            if (not combined or brief.access == "write") and brief.acceptance_criteria:
                return True
    return False
