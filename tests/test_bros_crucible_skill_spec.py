"""Offline 3-layer contract gate and 21 runtime regressions for `/bros-crucible`."""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
import runpy
import sqlite3
import subprocess
import sys
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError
from test_docs_surface_drift_spec import (
    MODEL_VISIBLE_TOOLS, OH_BROS_TOKEN_RE, PACKAGED_PLUGIN_DIR, PLUGIN_DIR, REPO_ROOT, SERVER_TOOLS,
)
from test_output_contract_spec import BACKSTAGE, FORBIDDEN

from oh_bros import bench, cli, mcp_server, runner, setup_cmd, task_ops
from oh_bros.adapters.registry import agent_adapter_supports_read_only_offline
from oh_bros.contracts import (
    AccessMode, AgentRecord, AuthState, BreakerState, CircuitBreakerRecord, ContextBudgetConfig,
    CredentialStatus, ExecutorKind, FailureKind, HealthLevel, HostStateSnapshot, ModeProbeResult,
    ModelOption, ModelTier, ObservedReport, RiskLevel, TaskBrief, TaskExecutionResult, TaskRole, TaskState,
    resolve_effective_context_policy, utc_now_iso,
)
from oh_bros.execution.arena_admission import admit_arena_context_and_budget
from oh_bros.execution.tool_budget import ToolBudgetContext, resolve_tool_budget
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality import arena_delivery, blind_review, report_parser
from oh_bros.quality.independence import collect_target_author_families, normalize_family
from oh_bros.quality.report_parser import parse_claimed_report
from oh_bros.routing.circuit_breaker import model_breaker_key
from oh_bros.routing.router import Router
from oh_bros.runtime_primitives import EFFORT_RANK
from oh_bros.storage.host_state import (
    _host_state_exists, inspect_host_state, load_host_state_readonly, save_host_state,
)
from oh_bros.storage.sqlite_ledger import Ledger, normalize_project_root
from oh_bros.task_ops import decide_task_operation, prepare_task_operation
from oh_bros.workspace import perforce
from oh_bros.workspace.isolation import detect_git_repo, snapshot_directory_hashes

CRUCIBLE_REL = "skills/bros-crucible/SKILL.md"
SIBLINGS = ("bros-arena", "bros-interrogate", "bros-forge")
CRUCIBLE_FOUR = ("bros-crucible", *SIBLINGS)
MIRROR_BASES = (PLUGIN_DIR, PACKAGED_PLUGIN_DIR)

# ── Layer 1 — Full 22/22 Sibling Section Ordered Skeleton ─────────────────────

ANCHOR_RE = re.compile(r"^(## [^\n]+|\*\*Host reply[^*\n]*\*\*|\*\*Worker evidence[^*\n]*\*\*)", re.MULTILINE)

EXPECTED_SIBLING_SKELETON: dict[str, tuple[str, ...]] = {
    "bros-arena": (
        "## Phase A — Frame",
        "## Phase B — Fan out (`competing_group`)",
        "## Phase C — Cross-judge",
        "## Phase D — Pick a base",
        "## Phase E — Graft",
        "## Phase F — Verify & Output",
        "**Host reply only (user language):**",
        "**Worker evidence (internal/L2)**",
    ),
    "bros-interrogate": (
        "## 1. Frame",
        "## 2. Fan out — Parallel Cross-Family Adversaries, No Early-Stop",
        "## 3. Verify & Survival Filter",
        "## 4. Output — Report-Only",
        "**Host reply only (user language):**",
        "**Worker evidence (internal/L2)**",
    ),
    "bros-forge": (
        "## When NOT to Use",
        "## 1. Frame",
        "## 2. Scout When Useful",
        "## 3. Deepen One Bounded Round",
        "## 4. Integrate and Verify",
        "## 5. Checkpoint and Deliver",
        "**Host reply only (user language):**",
        "**Worker evidence (internal/L2)**",
    ),
}


def _extract_anchor_sections(text: str) -> list[tuple[str, str]]:
    matches = list(ANCHOR_RE.finditer(text))
    return [
        (m.group(1), text[m.end() : (matches[i + 1].start() if i + 1 < len(matches) else len(text))].lstrip(":").strip())
        for i, m in enumerate(matches)
    ]


def _verify_sibling_skeleton(sibling: str, text: str) -> None:
    anchors = tuple(anchor for anchor, _ in _extract_anchor_sections(text))
    expected = EXPECTED_SIBLING_SKELETON[sibling]
    assert len(anchors) == len(set(anchors)), f"{sibling}: duplicate skeleton anchor(s): {anchors}"
    assert anchors == expected, f"{sibling}: skeleton drift: actual={anchors} expected={expected}"


@pytest.mark.parametrize("base", MIRROR_BASES, ids=("source", "packaged"))
def test_layer1_full_22_sibling_section_ordered_skeleton(base: Path) -> None:
    total = headings = replies = 0
    for sibling in SIBLINGS:
        _verify_sibling_skeleton(sibling, (base / "skills" / sibling / "SKILL.md").read_text(encoding="utf-8"))
        anchors = EXPECTED_SIBLING_SKELETON[sibling]
        total += len(anchors)
        headings += sum(a.startswith("## ") for a in anchors)
        replies += sum(a.startswith("**") for a in anchors)
    assert (total, headings, replies) == (22, 16, 6)


def test_layer1_skeleton_fails_closed_on_mutation() -> None:
    text = (PLUGIN_DIR / "skills/bros-arena/SKILL.md").read_text(encoding="utf-8")
    for mutated in (
        text + "\n## Phase G — Extra\n- extra\n",
        text.replace("## Phase D — Pick a base\n", ""),
        text.replace("## Phase D — Pick a base", "## Phase D — Choose Base"),
        text.replace("## Phase D — Pick a base", "## Phase E — Graft", 1),
    ):
        with pytest.raises(AssertionError):
            _verify_sibling_skeleton("bros-arena", mutated)


# ── Layer 2 — Clause-Level Conflict Canary, Mutations & Backtick Value Pins ───

ALL_O_IDS = frozenset({
    "O-ALL-1", "O-ALL-2", "O-ALL-3",
    "O-ARENA-1", "O-ARENA-2", "O-ARENA-3", "O-ARENA-4",
    "O-INTERR-1", "O-INTERR-2", "O-INTERR-3",
    "O-FORGE-1", "O-FORGE-2", "O-FORGE-3", "O-FORGE-4", "O-FORGE-5",
})
ALL_V_IDS = frozenset({"V1", "V2", "V3", "V4"})
ALL_OVERRIDE_IDS = ALL_O_IDS | ALL_V_IDS
VALID_DISPOSITIONS = ALL_OVERRIDE_IDS | {"compatible", "prohibition"}
PROHIBITION_CUE_RE = re.compile(
    r"\b(?:never|do not|don't|no|without|not|omit|cannot|refuse|hide|avoid|skip)\b", re.IGNORECASE,
)

CONFLICT_CLASSES: dict[str, re.Pattern[str]] = {
    "Activation": re.compile(
        r"\b(?:invoke|handoff|hand off|handing off|redirect|pivot|opt-in|auto-trigger|slash|"
        r"when not to use|pre-authorized|bros-(?:arena|forge|interrogate|orchestrate|review|bugfix|how|why|crucible))\b",
        re.IGNORECASE,
    ),
    "Delivery": re.compile(
        r"\b(?:l1|l2|host reply|worker evidence|mission\.md|ob-|assumption:|review_ok|no inline|"
        r"open questions|path:line|deliver|report-only|inline code|call chains|rule 3)\b",
        re.IGNORECASE,
    ),
    "Dispatch": re.compile(
        r"\b(?:oh_bros_prepare|oh-bros exec|oh_bros_native_ack|oh_bros_report_submit|oh_bros_decide|"
        r"lease_token|expected_attempt|expected_revision|worktree_path|stop calling tools|"
        r"execute every prepared|wait for all|acknowledge_findings|built-in subagent|continue|reroute|cancel|accept)\b",
        re.IGNORECASE,
    ),
    "Mutation": re.compile(
        r'(?:access="write"|\b(?:write_scope|write task|edit|modify|save design|save the|commit|'
        r"stash|oh-bros apply|apply|index|isolated copy|read-only|strictly read-only|code arenas|repair)\b)",
        re.IGNORECASE,
    ),
    "Competition": re.compile(
        r"\b(?:competing_group|rubric|candidate a|cross-judge|pick|graft|arena_meta_ref|re-score|"
        r"re-graft|losing|winning base|min 2|3–6 criteria|best-of-n|hidden scoring|judge)\b",
        re.IGNORECASE,
    ),
    "Verification": re.compile(
        r'(?:challenge="pass"|\b(?:verify|verified|verification|repro|probe|complete|partial|blocked|'
        r"dropped|drop counts|dissent|fatal premise|non-compensatory|readiness|claimed\.status|result_json|"
        r"next_offset|exists=false|review_target|frozen checks|allowed=true|override_reason|unverified|"
        r"refuted|undetermined|supported|recheck|truncation|escalate)\b)",
        re.IGNORECASE,
    ),
    "Network": re.compile(
        r"(?:`scoped`|scoped\s+(?:mode|isolation|policy|plus|source|access)|\b(?:network_policy|source policy|"
        r"offline|web|search_web|native:browser|native:research|external url|scout|scouting|firewall|sandbox|retrieval|"
        r"private code|secrets|internal paths|queries)\b)",
        re.IGNORECASE,
    ),
    "Progress": re.compile(
        r'(?:view="recovery"|--save-state|\b(?:round|rounds|max_rounds|stage_round|hard cap|'
        r"automatic next round|automatically|checkpoint|finalize|finalized|needs_decision|early-stop|"
        r"retry|retries|host_state|compaction|monotonic|0-worker|pre-mortem|re-run|re-frame)\b)",
        re.IGNORECASE,
    ),
    "Routing": re.compile(
        r'(?:role="(?:design|explore|verify_review)"|\b(?:oh_bros_discover|flagship|workhorse|effort|xhigh|'
        r"r-iq|downgrade|family|families|exclude_families|native:self|exempt_specialized|model slugs)\b)",
        re.IGNORECASE,
    ),
    "Context": re.compile(
        r"(?:`background`|background dropping|\b(?:upstream_refs|render_worker_prompt|untracked|git diff|"
        r"git status|head|baseline|context selector|sha-256|untrusted data|oh_bros_artifact|oh_bros_status|"
        r"600-char|sanitized)\b)",
        re.IGNORECASE,
    ),
}


def _split_operative_clauses(body: str) -> list[str]:
    paras: list[str] = []
    buf: list[str] = []
    for line in body.splitlines():
        s = line.strip()
        if not s:
            if buf:
                paras.append(" ".join(buf))
                buf = []
        elif re.match(r"^-\s+", s):
            if buf:
                paras.append(" ".join(buf))
            buf = [re.sub(r"^-\s+", "", s)]
        else:
            buf.append(s)
    if buf:
        paras.append(" ".join(buf))
    return [
        norm for para in paras
        for part in re.split(r"(?<!\be\.g\.)(?<!\bi\.e\.)(?<!\bvs\.)(?<=[.!?])\s+", " ".join(para.split()))
        if (norm := " ".join(part.split()))
    ]


def _clause_id(clause: str) -> str:
    return hashlib.sha256(clause.encode("utf-8")).hexdigest()[:12]


_SECTION_AUDIT_SPEC: dict[tuple[str, str], dict[str, dict[str, str]]] = {
    ("bros-arena", "## Phase A — Frame"): {
        "37e94e20a629": {"Mutation": "O-ARENA-1"},
        "686212a92cb8": {"Competition": "O-ARENA-2"},
        "83c0a69a80fa": {"Competition": "O-ARENA-1", "Routing": "V4"},
    },
    ("bros-arena", "## Phase B — Fan out (`competing_group`)"): {
        "4bb6fa6df9b3": {"Mutation": "O-ARENA-1", "Competition": "O-ARENA-1", "Routing": "O-ARENA-1"},
        "d714035e0211": {"Competition": "compatible"},
        "cacd1317d644": {"Mutation": "O-ARENA-1"},
        "c596710b57ce": {"Competition": "compatible"},
        "0bef31bda5e2": {"Competition": "O-ARENA-1"},
        "4166144084e6": {"Competition": "O-ARENA-3"},
        "f21fa493da96": {"Dispatch": "O-ALL-3"},
        "e3da4d714efe": {"Dispatch": "O-ALL-3"},
        "f7d4458094ff": {"Activation": "O-ALL-3", "Dispatch": "O-ALL-3"},
        "79c66f7f7c68": {"Competition": "O-ARENA-2"},
    },
    ("bros-arena", "## Phase C — Cross-judge"): {
        "127ee9ce1087": {"Mutation": "compatible", "Competition": "O-ARENA-3", "Verification": "O-ARENA-3"},
        "03deec37d212": {"Context": "O-ARENA-3"},
        "5bcd46d94507": {"Competition": "O-ARENA-3"},
        "96dfe2082eff": {"Competition": "O-ARENA-3"},
        "b19e6a59d752": {"Competition": "O-ARENA-4"},
        "916c4d4707f2": {"Context": "O-ARENA-3"},
        "00c11578b2c9": {"Progress": "O-ARENA-3"},
        "e5bb63802a90": {"Competition": "O-ARENA-3"},
        "390e2486042d": {"Mutation": "compatible", "Competition": "O-ARENA-3"},
        "a43adc49cc7e": {"Competition": "O-ARENA-3", "Verification": "O-ARENA-3"},
        "832ae3c79ac0": {"Competition": "O-ARENA-3"},
        "eff126f7db8a": {"Mutation": "O-ARENA-1", "Competition": "O-ARENA-1", "Context": "O-ARENA-1"},
        "d03002c461cd": {"Dispatch": "O-ALL-3", "Mutation": "compatible", "Competition": "O-ARENA-3", "Routing": "O-ARENA-3"},
        "ebb6af1d7dcf": {"Dispatch": "O-ALL-3", "Competition": "O-ARENA-3"},
        "e3da4d714efe": {"Dispatch": "O-ALL-3"},
        "05b223e1f119": {"Activation": "O-ALL-3", "Dispatch": "O-ALL-3"},
        "355a3a3b2322": {"Context": "O-ARENA-3"},
        "821bf4f70375": {"Verification": "O-ARENA-3"},
        "12dbfd397e56": {"Competition": "O-ARENA-3"},
        "c6b1872c1fc8": {"Dispatch": "prohibition", "Verification": "prohibition"},
        "87d20e644d60": {"Competition": "O-ARENA-4"},
        "689fd2db7c94": {"Progress": "O-ARENA-4"},
        "8bf6cb2558ac": {"Competition": "O-ARENA-4"},
        "4b154a6d3b15": {"Competition": "O-ARENA-4"},
        "a5dc7584b0e7": {"Competition": "O-ARENA-4"},
        "5f117899b1ab": {"Competition": "O-ARENA-4"},
    },
    ("bros-arena", "## Phase D — Pick a base"): {
        "622886232498": {"Competition": "O-ARENA-4"},
        "9f9dd37a5459": {"Competition": "O-ARENA-4"},
    },
    ("bros-arena", "## Phase E — Graft"): {
        "f7720a7fbd4d": {"Competition": "O-ARENA-4"},
        "7c4bd2191166": {"Progress": "O-ARENA-4"},
        "eb086204aa64": {"Competition": "O-ARENA-4"},
        "cc9f3dd30508": {"Dispatch": "O-ARENA-1", "Competition": "O-ARENA-1"},
    },
    ("bros-arena", "## Phase F — Verify & Output"): {
        "5dbc0a021918": {"Activation": "O-ARENA-1", "Mutation": "O-ARENA-1", "Verification": "O-ARENA-1", "Routing": "O-ARENA-1"},
        "2a09b2623404": {"Verification": "O-ARENA-1"},
        "ab3f9a19b11d": {"Mutation": "O-ARENA-1", "Verification": "O-ARENA-1"},
        "c2517ec0d214": {"Verification": "O-ARENA-1"},
        "20d8e5b9b9a8": {"Delivery": "O-ARENA-1", "Mutation": "O-ARENA-1"},
        "979b969945ad": {"Activation": "O-ARENA-1"},
        "58d93b7524c4": {"Delivery": "O-ALL-2"},
        "f66034d31fa4": {"Activation": "O-ALL-1", "Delivery": "O-ALL-2", "Mutation": "prohibition", "Competition": "O-ARENA-3", "Verification": "O-ARENA-3", "Routing": "compatible"},
        "133c05781d6c": {"Competition": "O-ARENA-4", "Verification": "compatible", "Progress": "O-ARENA-4"},
    },
    ("bros-arena", "**Host reply only (user language):**"): {
        "941671ef625a": {"Delivery": "O-ALL-2", "Competition": "O-ALL-2", "Verification": "O-ALL-2"},
        "0d30dfffbcef": {"Verification": "O-ALL-2"},
        "d370cd9c214b": {"Routing": "prohibition"},
        "32a015fea6b4": {"Delivery": "prohibition"},
    },
    ("bros-arena", "**Worker evidence (internal/L2)**"): {
        "4f8f592b82fc": {"Delivery": "O-ALL-2"},
        "edbd5b7ed37b": {"Competition": "O-ALL-2", "Verification": "O-ALL-2"},
        "9feb8e306b25": {"Context": "compatible"},
    },
    ("bros-interrogate", "## 1. Frame"): {
        "f48e83e91123": {"Delivery": "compatible"},
        "ca18c9c447f0": {"Dispatch": "prohibition", "Mutation": "prohibition"},
        "18d563d54a9e": {"Dispatch": "O-ALL-3"},
    },
    ("bros-interrogate", "## 2. Fan out — Parallel Cross-Family Adversaries, No Early-Stop"): {
        "2ca15fc1de95": {"Routing": "O-INTERR-1"},
        "9b7f5cae1366": {"Dispatch": "O-INTERR-1", "Verification": "O-INTERR-1", "Routing": "O-INTERR-1"},
        "1d9ab90e16fb": {"Context": "compatible"},
        "7106459a5180": {"Context": "V2"},
        "8aa166261690": {"Verification": "O-INTERR-3"},
        "6675b6e7f76f": {"Mutation": "O-INTERR-3"},
        "8665f8d6ba77": {"Verification": "compatible"},
        "cb8d8108f1ca": {"Mutation": "prohibition", "Verification": "prohibition"},
        "4914cf052078": {"Delivery": "compatible", "Verification": "compatible"},
        "b5ec6cfb8d7d": {"Dispatch": "O-ALL-3"},
        "85d78b807b13": {"Dispatch": "O-ALL-3"},
        "72067125d659": {"Dispatch": "O-ALL-3"},
        "e3da4d714efe": {"Dispatch": "O-ALL-3"},
        "f7d4458094ff": {"Activation": "O-ALL-3", "Dispatch": "O-ALL-3"},
        "0a0fe1359c65": {"Dispatch": "O-INTERR-1"},
        "a7e852c46302": {"Verification": "V1", "Context": "V1"},
        "698a3447d596": {"Verification": "V1"},
        "69b9c9fdab63": {"Verification": "V1"},
        "c621f090d3a0": {"Routing": "V4"},
        "75117c03767c": {"Verification": "V3"},
        "fc938f506f8c": {"Verification": "V3", "Routing": "V4"},
        "909f3eb3edcf": {"Dispatch": "O-ALL-3", "Progress": "O-ALL-3"},
    },
    ("bros-interrogate", "## 3. Verify & Survival Filter"): {
        "c7f85283450a": {"Competition": "O-INTERR-2", "Verification": "O-INTERR-2"},
        "8624654c87d3": {"Verification": "O-INTERR-2", "Progress": "O-INTERR-3"},
        "f4388e136309": {"Verification": "O-INTERR-2"},
        "ea7c8371620b": {"Verification": "O-INTERR-2"},
    },
    ("bros-interrogate", "## 4. Output — Report-Only"): {
        "c7dfa8943129": {"Mutation": "compatible", "Verification": "V1"},
        "ed4e7ea2f3ff": {"Activation": "O-ALL-1", "Verification": "O-ALL-1"},
        "700789aca44c": {"Verification": "prohibition"},
    },
    ("bros-interrogate", "**Host reply only (user language):**"): {
        "63043914ade4": {"Delivery": "O-ALL-2"},
        "a8a64be67a54": {"Routing": "O-ALL-2", "Context": "O-ALL-2"},
        "b50735d920fd": {"Verification": "O-INTERR-2", "Routing": "O-INTERR-2"},
        "c3b4dd5b3126": {"Verification": "O-INTERR-2"},
        "8a42a674bccc": {"Verification": "O-INTERR-2"},
        "801462636060": {"Verification": "O-INTERR-2"},
        "a138756704d2": {"Verification": "O-ALL-2"},
        "0104fb419708": {"Verification": "O-ALL-2"},
        "32a015fea6b4": {"Delivery": "prohibition"},
        "ad2484367762": {"Verification": "O-ALL-2"},
    },
    ("bros-interrogate", "**Worker evidence (internal/L2)**"): {
        "f1f924681c5d": {"Delivery": "O-ALL-2", "Verification": "O-ALL-2"},
        "9feb8e306b25": {"Context": "compatible"},
    },
    ("bros-forge", "## When NOT to Use"): {
        "708e3fc94b05": {"Activation": "O-ALL-1", "Verification": "O-ALL-1"},
        "1ec8e0322df6": {"Activation": "O-ALL-1"},
        "cae76f2b781d": {"Activation": "O-ALL-1"},
        "5d93f2a011f8": {"Activation": "O-ALL-1"},
        "04ef0352f077": {"Activation": "O-ALL-1"},
        "1370f3f73516": {"Activation": "O-ALL-1"},
        "c1ad2424e2e3": {"Activation": "O-ALL-1"},
        "3cd63e5619d7": {"Activation": "prohibition", "Progress": "prohibition"},
        "a07aeb2e31e7": {"Delivery": "prohibition", "Verification": "prohibition"},
    },
    ("bros-forge", "## 1. Frame"): {
        "552b957abb91": {"Routing": "V4"},
        "1bab3c272934": {"Network": "compatible", "Context": "compatible"},
        "786092658c24": {"Competition": "O-FORGE-1"},
        "e1435b82fd40": {"Activation": "O-ALL-1"},
        "dcee17805ae8": {"Verification": "O-FORGE-2"},
        "d579b86ed43f": {"Delivery": "O-ALL-2"},
        "b609480ac57b": {"Context": "V1"},
        "33f15376433f": {"Context": "compatible"},
        "e6278855d322": {"Verification": "O-FORGE-3", "Progress": "O-FORGE-3", "Context": "O-FORGE-3"},
        "e64cd1b94fde": {"Progress": "O-FORGE-3"},
        "d68a439a8230": {"Mutation": "compatible", "Progress": "O-FORGE-3", "Context": "O-FORGE-3"},
        "9ff8f24442bd": {"Mutation": "prohibition"},
        "c0951b7a8d7b": {"Activation": "O-ALL-1", "Mutation": "prohibition", "Progress": "prohibition"},
    },
    ("bros-forge", "## 2. Scout When Useful"): {
        "2cdfac84dd80": {"Network": "prohibition"},
        "5a4d1af8d5b4": {"Network": "O-FORGE-2"},
        "b824c55576c1": {"Network": "O-FORGE-2"},
        "b27e32b9ec4d": {"Network": "O-FORGE-2"},
        "a5d4e692fdbb": {"Verification": "O-FORGE-2", "Network": "O-FORGE-2"},
        "fcfd082828d8": {"Network": "prohibition"},
        "9cbe6204df1f": {"Verification": "compatible", "Network": "compatible"},
        "b88a4bc7a2c9": {"Dispatch": "compatible", "Verification": "compatible", "Network": "O-FORGE-2"},
        "db6adcf8404d": {"Network": "compatible", "Context": "compatible"},
        "158e67aadbe2": {"Network": "compatible"},
        "3c8a31a1374e": {"Network": "O-FORGE-2"},
    },
    ("bros-forge", "## 3. Deepen One Bounded Round"): {
        "cf9f4e4578f3": {"Routing": "V4"},
        "7cf53e43ae0f": {"Progress": "O-FORGE-3"},
        "a0baecf21ab3": {"Routing": "O-FORGE-4"},
        "48c4d948781b": {"Progress": "O-FORGE-4"},
        "4e057eacffdb": {"Network": "compatible", "Progress": "O-FORGE-3"},
        "633fcffc3311": {"Mutation": "prohibition", "Competition": "prohibition", "Verification": "prohibition"},
        "c690720c33f0": {"Routing": "prohibition"},
        "74e6847406ee": {"Dispatch": "O-ALL-3", "Network": "compatible", "Progress": "O-FORGE-3"},
        "8d499686d646": {"Mutation": "compatible"},
        "5b93618b14b0": {"Dispatch": "O-FORGE-5", "Context": "O-FORGE-5"},
        "b6970dbd985b": {"Verification": "compatible"},
        "6b949418cb32": {"Verification": "O-FORGE-4"},
        "98345ba0f32f": {"Dispatch": "O-ALL-3"},
        "0fbf6a3a9ec2": {"Dispatch": "O-ALL-3"},
        "d5602cbb48e5": {"Dispatch": "O-ALL-3", "Mutation": "compatible", "Verification": "compatible", "Network": "compatible", "Routing": "compatible"},
        "ccd8caa1254f": {"Activation": "O-ALL-3", "Dispatch": "O-ALL-3"},
    },
    ("bros-forge", "## 4. Integrate and Verify"): {
        "6afc2472ad86": {"Verification": "V1", "Context": "V1"},
        "940fc6bfd963": {"Verification": "V1"},
        "9fc982ffd8ef": {"Verification": "compatible"},
        "38529d3cf033": {"Verification": "compatible"},
        "90ded0bb3d0d": {"Verification": "O-FORGE-4"},
        "30441dc1fd9e": {"Dispatch": "O-ALL-3", "Mutation": "compatible"},
        "131bc10ba265": {"Verification": "O-FORGE-4"},
        "50540af98c66": {"Verification": "O-FORGE-4"},
        "37534ece17b0": {"Progress": "O-FORGE-3"},
        "402c63d74cdf": {"Activation": "O-FORGE-5", "Verification": "O-FORGE-5", "Progress": "O-FORGE-5"},
        "41f36dccf7e4": {"Verification": "compatible"},
        "75a23e54c044": {"Verification": "O-FORGE-5", "Progress": "O-FORGE-3"},
    },
    ("bros-forge", "## 5. Checkpoint and Deliver"): {
        "605140642bae": {"Progress": "O-FORGE-3"},
        "08af2ef9f7e6": {"Dispatch": "prohibition", "Progress": "prohibition"},
        "59dbd36c670f": {"Activation": "O-ALL-1", "Progress": "O-FORGE-3"},
        "c614ca22cc75": {"Progress": "prohibition"},
    },
    ("bros-forge", "**Host reply only (user language):**"): {
        "e24622727d71": {"Delivery": "O-ALL-2", "Mutation": "O-ALL-2", "Verification": "O-ALL-2", "Network": "O-ALL-2"},
        "f8bdae699f8b": {"Delivery": "O-ALL-2", "Verification": "O-ALL-2"},
        "aecb452b0ba1": {"Delivery": "prohibition"},
    },
    ("bros-forge", "**Worker evidence (internal/L2)**"): {
        "ea0539546d49": {"Delivery": "O-ALL-2", "Verification": "O-ALL-2"},
        "4e6a0c5cf360": {"Delivery": "V3"},
        "d6babe63faeb": {"Network": "compatible", "Context": "compatible"},
    },
}

CLAUSE_AUDIT_MAP: dict[tuple[str, str, str], dict[str, str]] = {
    (sib, sec, cid): mapping
    for (sib, sec), clauses in _SECTION_AUDIT_SPEC.items()
    for cid, mapping in clauses.items()
}


OVERLAY_OWNERS = {
    "## Precedence": ("O-ALL-1", "O-ALL-2", "O-ALL-3"),
    "## S0 Frame": (),
    "## State and recovery": (),
    "## Dispatch": (),
    "## Validate each slot": ("V1", "V2", "V3", "V4"),
    "## S1 Arena": ("O-ARENA-1", "O-ARENA-2", "O-ARENA-3", "O-ARENA-4"),
    "## S2 Interrogate": ("O-INTERR-1", "O-INTERR-2", "O-INTERR-3"),
    "## S3 Forge and Recheck": ("O-FORGE-1", "O-FORGE-2", "O-FORGE-3", "O-FORGE-4", "O-FORGE-5"),
    "## Closure": (),
    "**Host reply only (user language):**": (),
    "**Worker evidence (internal/L2)**": (),
}
OVERLAY_DEFINITION = re.compile(r"^(O-[A-Z]+-\d+|V\d+):", re.MULTILINE)
OVERLAY_BODY_SHA12 = {
    "O-ALL-1": "d6526b16f8b6", "O-ALL-2": "4b4c92883070", "O-ALL-3": "87b84e7c89b7",
    "## Dispatch": "409ea53ab76a",
    "V1": "3fe8a36a0263", "V2": "348d64b96276", "V3": "4c1bb3ed0756", "V4": "c719ccedc1e8",
    "O-ARENA-1": "d5f2872f30e8", "O-ARENA-2": "178f7c4bc4ac", "O-ARENA-3": "f0228bf18cdb", "O-ARENA-4": "228f75895f42",
    "O-INTERR-1": "ca45954905f3", "O-INTERR-2": "e48066892ec2", "O-INTERR-3": "f17be7de6137",
    "O-FORGE-1": "04144a72915e", "O-FORGE-2": "96183090f355", "O-FORGE-3": "d437adacc3b4",
    "O-FORGE-4": "81781633f5b8", "O-FORGE-5": "a7cb2984c444",
    "## Closure": "871f178c72ed",
}
OVERLAY_CLAUSES = {
    "O-INTERR-2": ("Only Complete advances or claims zero survivors.",),
    "O-ARENA-2": ("Reject partial.",),
    "V2": ("task_id/attempt", "rendered ## Background", "task+session_id", "never verify_review", "Never anchor deltas."),
    "V4": ("reroute lacks family: use CLI", "nonempty normalized agent+routed+host families",
           "observed.{agent_id,family,model,effort}"),
    "## Dispatch": ("Serialize gates.", "issued_attempts + prepared/queued", "+ batch size (retry 1) <= cap"),
    "## Closure": ('status="blocked"', 'status="active"', 'status="finalized"', 'status="pivoted"',
                   'payload.checkpoint="finalized"', 'payload.checkpoint="pivoted"', "--save-state version+1, same round."),
}


def _audit_overlay_bodies(crucible_text: str) -> None:
    sections = _extract_anchor_sections(crucible_text)
    anchors = tuple(section for section, _ in sections)
    assert anchors == tuple(OVERLAY_OWNERS), f"Unexpected overlay anchors: {anchors}"
    bodies = {}
    for section, body in sections:
        matches = list(OVERLAY_DEFINITION.finditer(body))
        ids = tuple(m[1] for m in matches)
        assert ids == OVERLAY_OWNERS[section], f"Unexpected override ownership in {section}: {ids}"
        if section in ("## Dispatch", "## Closure"):
            bodies[section] = " ".join(body.split())
        for i, match in enumerate(matches):
            end = matches[i + 1].start() if i + 1 < len(matches) else len(body)
            bodies[match[1]] = " ".join(body[match.end():end].split())

    for key, clauses in OVERLAY_CLAUSES.items():
        for clause in clauses:
            assert clause in bodies[key], f"Missing {key} clause {clause!r}"
    assert len(bodies) == 21 and bodies.keys() == OVERLAY_BODY_SHA12.keys()
    for key, text in bodies.items():
        assert _clause_id(text) == OVERLAY_BODY_SHA12[key], f"Overlay body changed for {key}: {text}"


def _audit_conflict_canary(
    sibling_texts: dict[str, str],
    crucible_text: str,
    audit_map: dict[tuple[str, str, str], dict[str, str]] = CLAUSE_AUDIT_MAP,
) -> None:
    definitions = Counter(OVERLAY_DEFINITION.findall(crucible_text))
    assert definitions == Counter(ALL_OVERRIDE_IDS), f"Unexpected overlay definitions: {definitions}"
    _audit_overlay_bodies(crucible_text)
    seen_keys: set[tuple[str, str, str]] = set()
    referenced_ids: set[str] = set()
    covered_classes: set[str] = set()
    for sibling, text in sibling_texts.items():
        _verify_sibling_skeleton(sibling, text)
        for section, body in _extract_anchor_sections(text):
            counts: Counter[tuple[str, str]] = Counter()
            for clause in _split_operative_clauses(body):
                matched = [cls for cls, rx in CONFLICT_CLASSES.items() if rx.search(clause)]
                if not matched and sibling == "bros-arena" and section in EXPECTED_SIBLING_SKELETON["bros-arena"][1:3]:
                    matched = ["Competition"]
                if not matched:
                    continue
                cid = _clause_id(clause)
                key = (sibling, section, cid)
                counts[(section, cid)] += 1
                assert counts[(section, cid)] == 1, f"Duplicate matched clause in ({sibling}, {section}): {clause!r}"
                assert key in audit_map, f"Unaudited clause ({sibling}, {section}, {cid}) {matched}: {clause!r}"
                entry = audit_map[key]
                assert set(entry) == set(matched), f"Class mismatch for {key}: actual={matched} audited={sorted(entry)}"
                for cls, disp in entry.items():
                    covered_classes.add(cls)
                    assert disp in VALID_DISPOSITIONS, f"Unknown disposition {disp!r}"
                    if disp == "prohibition":
                        assert PROHIBITION_CUE_RE.search(clause), f"Non-negative clause audited as prohibition: {clause!r}"
                    elif disp in ALL_OVERRIDE_IDS:
                        assert re.search(rf"\b{re.escape(disp)}\b", crucible_text), f"Missing Override ID {disp!r}"
                        referenced_ids.add(disp)
                seen_keys.add(key)
    assert not (set(audit_map) - seen_keys), f"Stale audit entries: {sorted(set(audit_map) - seen_keys)[:5]}"
    assert covered_classes == set(CONFLICT_CLASSES)
    assert referenced_ids >= ALL_OVERRIDE_IDS


def _load_texts(base: Path) -> tuple[dict[str, str], str]:
    return (
        {sib: (base / "skills" / sib / "SKILL.md").read_text(encoding="utf-8") for sib in SIBLINGS},
        (base / CRUCIBLE_REL).read_text(encoding="utf-8"),
    )


@pytest.mark.parametrize("base", MIRROR_BASES, ids=("source", "packaged"))
def test_layer2_conflict_canary_audits_all_10_classes_and_15_overrides(base: Path) -> None:
    assert len(_SECTION_AUDIT_SPEC) == 22
    assert len(CLAUSE_AUDIT_MAP) == 176
    _audit_conflict_canary(*_load_texts(base))


def test_layer2_8_in_memory_mutation_self_tests() -> None:
    sibs, cruc = _load_texts(PLUGIN_DIR)
    moved = "If a candidate drops out, proceed with N-1 (min 2)\n  and note the dropout."
    dup = "- Read every candidate end-to-end, score criterion-by-criterion on the Rubric, and\n  compare with the cross-judge."
    failing_mutations: list[tuple[dict[str, str], str, dict[tuple[str, str, str], dict[str, str]]]] = [
        # (m1) inject positive write instruction
        ({**sibs, "bros-forge": sibs["bros-forge"].replace("## 1. Frame\n", '## 1. Frame\n- Edit repo with `access="write"`.\n', 1)}, cruc, CLAUSE_AUDIT_MAP),
        # (m2) flip a prohibition to an allowance
        ({**sibs, "bros-forge": sibs["bros-forge"].replace("Never invoke another skill automatically; every handoff needs explicit user\nchoice.", "Always invoke another skill automatically; handoffs skip user\nchoice.", 1)}, cruc, CLAUSE_AUDIT_MAP),
        # (m3) move a clause across sections
        ({**sibs, "bros-arena": sibs["bros-arena"].replace(f" {moved}", "", 1).replace("## Phase A — Frame\n", f"## Phase A — Frame\n- {moved}\n", 1)}, cruc, CLAUSE_AUDIT_MAP),
        # (m4) duplicate a positive clause
        ({**sibs, "bros-arena": sibs["bros-arena"].replace(dup, f"{dup}\n{dup}", 1)}, cruc, CLAUSE_AUDIT_MAP),
        # (m5) inject network_policy="web" into bros-interrogate
        ({**sibs, "bros-interrogate": sibs["bros-interrogate"].replace("## 2. Fan out — Parallel Cross-Family Adversaries, No Early-Stop\n", '## 2. Fan out — Parallel Cross-Family Adversaries, No Early-Stop\n- Use `network_policy="web"` for adversaries.\n', 1)}, cruc, CLAUSE_AUDIT_MAP),
        # (m6) inject automatic next-round progression into bros-forge
        ({**sibs, "bros-forge": sibs["bros-forge"].replace("## 5. Checkpoint and Deliver\n", "## 5. Checkpoint and Deliver\n- Automatically start round 2 whenever open gaps remain.\n", 1)}, cruc, CLAUSE_AUDIT_MAP),
        # (m7a) delete an override matrix entry
        (sibs, cruc, {k: v for k, v in CLAUSE_AUDIT_MAP.items() if k != ("bros-arena", "## Phase A — Frame", "686212a92cb8")}),
        # (m7b) delete an Override ID from bros-crucible/SKILL.md
        (sibs, cruc.replace("O-FORGE-3", "O-REMOVED"), CLAUSE_AUDIT_MAP),
    ]
    for mut_sibs, mut_cruc, mut_map in failing_mutations:
        with pytest.raises(AssertionError):
            _audit_conflict_canary(mut_sibs, mut_cruc, audit_map=mut_map)

    # (m8) whitespace/line-wrap-only change -> PASS
    m8 = {sib: re.sub(r"\n  ([a-zA-Z`(*])", r"   \1", txt).replace("  ", "    ") for sib, txt in sibs.items()}
    assert m8 != sibs
    _audit_conflict_canary(m8, cruc)
    _check_phase_c_backticks(m8["bros-arena"])

    for old, new, diagnostic in (
        ("Only Complete advances", "Partial advances", "O-INTERR-2"),  # m9
        ("Reject partial.", "Accept partial.", "O-ARENA-2"),  # m10
        ('status="finalized"', 'status="active"', "## Closure"),  # m11
        ('status="pivoted"', 'status="active"', "## Closure"),  # m12
        ("Never anchor deltas.", "Always anchor deltas.", "V2"),  # m13
        ("nonempty normalized", "filter unknown normalized", "V4"),  # m14
        ("+ batch size (retry 1)", "+ 1 (retry 1)", "## Dispatch"),  # m15
        ("## Closure\n", "## Closure\n## Closure\n", "overlay anchors"),  # m16
    ):
        assert old in cruc
        with pytest.raises(AssertionError, match=diagnostic):
            _audit_conflict_canary(sibs, cruc.replace(old, new, 1))

    definition = "O-ALL-2: L1/L2 replaces replies.\n"
    assert definition in cruc
    m17 = cruc.replace(definition, "", 1).replace("## S0 Frame\n", "## S0 Frame\n" + definition)
    with pytest.raises(AssertionError, match="override ownership"):
        _audit_conflict_canary(sibs, m17)
    m18 = cruc.replace("Check rendered ## Background", "Check   rendered\n  ## Background")
    assert m18 != cruc
    _audit_conflict_canary(sibs, m18)
    privacy = "Never include private code, secrets or internal paths in queries."
    m19 = sibs["bros-forge"].replace(privacy, privacy.replace("Never", "Always"))
    with pytest.raises(AssertionError, match="Unaudited clause"):
        _audit_conflict_canary({**sibs, "bros-forge": m19}, cruc)
    m20 = cruc.replace("## S0 Frame\n", "## S0 Frame\n" + definition)
    with pytest.raises(AssertionError, match="overlay definitions"):
        _audit_conflict_canary(sibs, m20)
    # Copying just the body keeps the ID counts, ownership and key clauses intact.
    body_copy = cruc.replace("O-FORGE-2: No rescouting or reopening drops.", "O-FORGE-2: L1/L2 replaces replies.")
    with pytest.raises(AssertionError, match="Overlay body changed for O-FORGE-2"):
        _audit_conflict_canary(sibs, body_copy)


EXACT_VALUE_PINS: dict[str, tuple[str, ...]] = {
    "bros-arena": (
        "3–6 criteria", "min 2", "15,000–25,000 characters", "3,500 words", "soft target", "sidecars", "losslessly",
        '`review_target="competing_group:<group_name>"`', "`arena_meta_ref`", "`runs/<run_id>/arena/snapshots/<binding_sha256>/`",
        "`runs/<run_id>/arena/<group_name>.meta.json`", "`reviews/blind-arena-*`", "`oh_bros_artifact`",
        "`full_inline`", "`chunks`", "`unavailable`", '`oh_bros_status(run_id, view="focus")`',
        "`arena_cov`", '`arena_verdict="pass"`', "`result_json.observed`", "`arena_delivery_mode`",
        "`arena_candidates_covered`", "`arena_candidates_total`", '`review_verdict="pass"`', "`review_coverage_ok=true`",
        "`findings_logged`", "`cancelled`", "`superseded`", "`oh_bros_arena_result(run_id, competing_group)`",
        "`binding_sha256`", "`task_id`", "`sealed=true`",
    ),
    "bros-interrogate": ("WITHOUT `review_target`", "Complete", "Partial", "Blocked"),
    "bros-forge": ("max_rounds: 2", "unspecified -> `offline`", "hard cap: 2 forge rounds total"),
}


EXPECTED_PHASE_C_BACKTICKS = (
    'review_target="competing_group:<group_name>"', "background", "Candidate A/B/C",
    "runs/<run_id>/arena/snapshots/<binding_sha256>/", "arena_meta_ref", "meta.json",
    "runs/<run_id>/arena/<group_name>.meta.json", "reviews/blind-arena-*", "oh_bros_artifact",
    "full_inline", "chunks", "unavailable", "oh_bros_status(run_id)", "oh_bros_artifact(ref, offset, limit)",
    "Candidate A/B/C", 'oh_bros_prepare(role="verify_review", access="read_only", exclude_families=[...])',
    "oh-bros exec <task_id>", 'executor == "cli"', 'executor == "native"', "lease_token", "expected_attempt",
    "expected_revision", "oh_bros_native_ack", "oh_bros_report_submit", "[oh-bros task=<task_id>]", "worktree_path",
    "oh_bros_report_submit(...)", 'oh_bros_status(run_id, view="focus")', "arena_cov", 'arena_verdict="pass"',
    "result_json.observed", "arena_delivery_mode", "arena_candidates_covered", "arena_candidates_total",
    'review_verdict="pass"', "review_coverage_ok=true", "unverified", "findings_logged", "cancelled", "superseded",
    "needs_decision", "succeeded", "accepted", "oh_bros_arena_result(run_id, competing_group)", "group_name",
    "binding_sha256", "task_id", "sealed=true",
)


def _check_phase_c_backticks(text: str) -> None:
    body = dict(_extract_anchor_sections(text))[EXPECTED_SIBLING_SKELETON["bros-arena"][2]]
    normalized = " ".join(body.split())
    assert tuple(re.findall(r"`([^`]+)`", normalized)) == EXPECTED_PHASE_C_BACKTICKS


def _check_value_pins(sibling: str, text: str) -> None:
    norm = " ".join(text.split())
    for pin in EXACT_VALUE_PINS[sibling]:
        assert pin in norm, f"{sibling}: missing exact value pin {pin!r}"


@pytest.mark.parametrize("base", MIRROR_BASES, ids=("source", "packaged"))
def test_layer2_exact_backtick_value_pins_both_mirrors(base: Path) -> None:
    assert sum(map(len, EXACT_VALUE_PINS.values())) == 39
    assert len(EXPECTED_PHASE_C_BACKTICKS) == 48
    sibs, cruc = _load_texts(base)
    for sibling, text in sibs.items():
        _check_value_pins(sibling, text)
    arena = sibs["bros-arena"]
    _check_phase_c_backticks(arena)
    reflow = arena.replace('role="verify_review", access=', 'role="verify_review",\n    access=')
    assert reflow != arena
    _check_phase_c_backticks(reflow)
    _check_value_pins("bros-arena", reflow)
    _audit_conflict_canary({**sibs, "bros-arena": reflow}, cruc)


def test_layer2_arena_fallback_and_overlay_mutations() -> None:
    sibs, cruc = _load_texts(PLUGIN_DIR)
    arena = sibs["bros-arena"]
    for sentence in ("Structure each report around the strongest evidence.", "If `sealed=true`, wait for the pending judges."):
        assert sentence in arena
        with pytest.raises(AssertionError, match="Stale audit entries"):
            _audit_conflict_canary({**sibs, "bros-arena": arena.replace(sentence, "")}, cruc)

    # Phase A also says "min 2", so a whole-document value pin alone cannot catch this drift.
    for old, new in (
        ("N-1 (min 2)", "N-1 (min 1)"),
        ("15,000–25,000 characters", "15,000–30,000 characters"),
        ("sidecars losslessly", "sidecars with truncation"),
    ):
        assert old in arena
        with pytest.raises(AssertionError, match="Unaudited clause"):
            _audit_conflict_canary({**sibs, "bros-arena": arena.replace(old, new, 1)}, cruc)

    phase_b = EXPECTED_SIBLING_SKELETON["bros-arena"][1]
    missing = CLAUSE_AUDIT_MAP.copy()
    del missing["bros-arena", phase_b, "c596710b57ce"]
    with pytest.raises(AssertionError, match="Unaudited clause"):
        _audit_conflict_canary(sibs, cruc, missing)
    stale = {**CLAUSE_AUDIT_MAP, ("bros-arena", phase_b, "000000000000"): {"Competition": "compatible"}}
    with pytest.raises(AssertionError, match="Stale audit entries"):
        _audit_conflict_canary(sibs, cruc, stale)
    with pytest.raises(AssertionError, match="overlay definitions"):
        _audit_conflict_canary(sibs, cruc + "\nO-ARENA-3: duplicate\n")


def test_layer2_phase_c_detects_broken_multiline_span_and_reordering() -> None:
    arena = _load_texts(PLUGIN_DIR)[0]["bros-arena"]
    for old, new in (
        ("`oh_bros_prepare(", "oh_bros_prepare("),
        ("`expected_attempt` and `expected_revision`", "`expected_revision` and `expected_attempt`"),
    ):
        assert old in arena
        with pytest.raises(AssertionError):
            _check_phase_c_backticks(arena.replace(old, new))


def test_layer2_value_pins_fail_on_backtick_removal_and_rule_inversion() -> None:
    texts = {sib: (PLUGIN_DIR / "skills" / sib / "SKILL.md").read_text(encoding="utf-8") for sib in SIBLINGS}
    for sib, old, new in (
        ("bros-interrogate", "WITHOUT `review_target`", "WITHOUT review_target"),
        ("bros-forge", "unspecified -> `offline`", "unspecified -> offline"),
        ("bros-forge", "max_rounds: 2", "max_rounds: 3"),
        ("bros-forge", "hard cap: 2 forge rounds total", "hard cap: 3 forge rounds total"),
        ("bros-arena", "min 2", "min 1"),
        ("bros-arena", "15,000–25,000 characters", "10,000–25,000 characters"),
        ("bros-arena", "sidecars", "summaries"),
        ("bros-arena", "`sealed=true`", "`sealed=false`"),
        ("bros-arena", "`findings_logged`", "`succeeded`"),
        ("bros-arena", "`review_coverage_ok=true`", "`review_coverage_ok=false`"),
        ("bros-arena", "`chunks`", "`full_inline`"),
    ):
        with pytest.raises(AssertionError):
            _check_value_pins(sib, texts[sib].replace(old, new))


# ── Layer 3 (Static & Install) — Overlay, Anti-Paste, L1, Dual-Layout, Sentinels

def _ngrams(tokens: list[str], n: int = 24) -> set[tuple[str, ...]]:
    return {tuple(tokens[i : i + n]) for i in range(max(0, len(tokens) - n + 1))}


def test_layer3_overlay_mirror_budget_quotes_and_tools() -> None:
    raw = (PLUGIN_DIR / CRUCIBLE_REL).read_bytes()
    assert raw == (PACKAGED_PLUGIN_DIR / CRUCIBLE_REL).read_bytes()
    assert b"\r" not in raw and raw.endswith(b"\n") and len(raw) <= 9828
    for base in MIRROR_BASES:
        combined = (base / "rules/AGENTS.md").stat().st_size + sum(
            (base / "skills" / name / "SKILL.md").stat().st_size for name in CRUCIBLE_FOUR
        )
        assert combined <= 39_991 <= 40_000
    text = raw.decode("utf-8")
    example = "“交叉验证并深化离线同步设计”"
    assert any(line.startswith("调用 `oh_bros_prepare`") and "`summary`" in line and example in line
               for line in text.splitlines())
    assert not set("‘’“”").intersection(text.replace(example, "", 1))
    assert len(SERVER_TOOLS) == 10 and "oh_bros_arena_result" in SERVER_TOOLS
    assert set(OH_BROS_TOKEN_RE.findall(text)) <= MODEL_VISIBLE_TOOLS


@pytest.mark.parametrize("base", MIRROR_BASES, ids=("source", "packaged"))
def test_layer3_dispatch_and_s1_arena_contract(base: Path) -> None:
    text = (base / CRUCIBLE_REL).read_text(encoding="utf-8")
    sections = dict(_extract_anchor_sections(text))
    dispatch = " ".join(sections["## Dispatch"].split())
    sequence = (
        "latest prepare/continue/reroute", "lease_token", "expected_attempt", "expected_revision",
        "oh_bros_native_ack", "replacement credentials", "heartbeats+submit",
        "[oh-bros task=<task_id>]", "worktree_path", "oh_bros_report_submit(...)",
    )
    positions = [dispatch.index(token) for token in sequence]
    assert all(a < b for a, b in zip(positions[:-1], positions[1:], strict=True))

    arena = " ".join(sections["## S1 Arena"].split())
    for clause in (
        "Known/configured judge window: aim 15k-25k chars/report.",
        "Else configure pre-S1 or fresh full_inline prompt <=16 KiB total, no history/chunks.",
        "At initial V1/V3 before judge prepare pin each candidate's index sha256 as report_sha256.",
        "Page with expected_sha256.",
        'Retry candidates same-family via reroute_agent="<same_agent_id>" + feedback only '
        "(fresh_full, no continue/auto/rework_reason/escalate_tier).",
        "Keep candidates succeeded through Pick/Graft.",
        "1 verify_review judge, exclude_families=host+candidate unions.",
        'Omit files. review_target="competing_group:<group>", nonempty rubric-only background.',
        "Never read sealed meta/packs.",
        "Pin arena_meta_ref parent binding. Re-pin blind_review retries/replacements "
        "via fresh prepare or current CLI task row/arena_delivery.json.",
        "Require rubric in prompt.md, scores per label/criterion, one Verdict in Summary.",
        "Outside Findings: Rubric coverage: free-text acknowledged OR all rubric lines verbatim.",
        "In result_json.observed require matching arena_binding_sha256, "
        "arena_delivery_mode full_inline or chunks (known window, judge reads all parts), "
        "arena_candidates_covered=arena_candidates_total=N, "
        'review_coverage_ok=true, review_verdict="pass" and oh_bros_status(run_id, '
        'view="focus",task_id=judge) arena_cov=N/N, arena_verdict="pass".',
        "Block any gap, unavailable or unverified. Ranking only.",
        "After pass close all judges. Reveal only via oh_bros_arena_result(run_id, "
        "group_name=group,task_id=judge,binding_sha256=pin). If sealed=true wait/recheck.",
        "Match binding/labels/tasks/attempts and pre-judge report_sha256 pins.",
        'view="index" then page each report_ref with expected_sha256=report_sha256.',
        "Block mismatch/error/stale_artifact. Recheck focus.",
    ):
        assert clause in arena, clause
    assert arena.count("fresh_full") == 1
    for obsolete in ("[Review pack body truncated:", 'Pin arena_meta_ref via view="index"'):
        assert obsolete not in " ".join(text.split())


@pytest.mark.parametrize("base", MIRROR_BASES, ids=("source", "packaged"))
def test_layer3_24_token_anti_paste_no_sibling_headings_or_html_comments(base: Path) -> None:
    cruc = (base / CRUCIBLE_REL).read_text(encoding="utf-8")
    assert "<!--" not in cruc
    cruc_lines = set(cruc.splitlines())
    cruc_ws, cruc_w = _ngrams(cruc.lower().split(), 24), _ngrams(re.findall(r"[a-z0-9_]+", cruc.lower()), 24)
    for sib in SIBLINGS:
        stxt = (base / "skills" / sib / "SKILL.md").read_text(encoding="utf-8")
        assert not (cruc_ws & _ngrams(stxt.lower().split(), 24))
        assert not (cruc_w & _ngrams(re.findall(r"[a-z0-9_]+", stxt.lower()), 24))
        for heading in EXPECTED_SIBLING_SKELETON[sib]:
            if heading.startswith("## "):
                assert heading not in cruc_lines


def test_layer3_crucible_l1_backstage_token_guard() -> None:
    for base in MIRROR_BASES:
        ordered = _extract_anchor_sections((base / CRUCIBLE_REL).read_text(encoding="utf-8"))
        sections = dict(ordered)
        heads = [h for h, _ in ordered]
        assert heads.index("**Host reply only (user language):**") < heads.index("**Worker evidence (internal/L2)**")
        l1_norm = " ".join(sections["**Host reply only (user language):**"].split())
        assert "plain depth/clamp (no backstage tokens)" in l1_norm
        assert "No inline code or call chains, path:line, diff, logs or IDs" in l1_norm
        v4_match = re.search(r"(?ms)^V4:.*?(?=\nV\d+:|\Z)", sections["## Validate each slot"])
        assert v4_match is not None
        assert "Raw tier/effort in L2 only; plain depth/clamp in L1" in " ".join(v4_match.group(0).split())
    sample = (
        "结论：采纳候选方案 B 并吸收候选方案 A 的幂等重放设计；评审边界为完整匿名包，质疑覆盖 2/2（完整）。\n"
        "已核实问题与修复：核实 1 项重放缺口（OB-12）并完成 7 项就绪检查；策略：离线，深度：标准高深度（未降档）。\n"
        "风险与未决问题：无。\nassumption: 首版沿用现有本地状态格式。\n"
        "状态：只读设计，未改仓库（[MISSION.md](file:///runs/r1/MISSION.md)）。下一步：确认定稿或指定深化缺口。"
    )
    assert FORBIDDEN.findall(sample) == []
    overlap = (
        "候选乙与主持模型同族，使用独立离线会话，最终选为基础方案，与外部盲评首选一致。"
        "为隐藏身份，评审材料删去了需求中的模型名称，盲评无法核实该模型的兼容性。"
        "两组非主持模型家族均已完成质疑，覆盖 2/2。"
    )
    assert FORBIDDEN.findall(overlap) == []
    for token in ("flagship", "xhigh", "task_id", *BACKSTAGE):
        assert token in FORBIDDEN.findall(f"状态说明：{token} 已记录。")


def test_layer3_dual_layout_setup_and_release_bundle_sync(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    release = runpy.run_path(str(REPO_ROOT / "scripts/verify_release_bundle.py"))
    names = setup_cmd.PLUGIN_SKILL_NAMES
    assert names == release["PLUGIN_SKILL_NAMES"]
    assert names.index("bros-crucible") > names.index("bros-bugfix")
    assert names[names.index("bros-arena") + 1] == "bros-forge"
    assert CRUCIBLE_REL in release["PLUGIN_REQUIRED_RELS"]
    assert f"assets/plugin/{CRUCIBLE_REL}" in release["PACKAGE_REQUIRED_RELS"]

    venv = (tmp_path / "venv").resolve()
    python = release["_venv_python"](venv)
    python.parent.mkdir(parents=True)
    python.touch()
    mcp = python.with_name("oh-bros-mcp" + python.suffix)
    mcp.touch()
    monkeypatch.setattr(setup_cmd, "_resolve_installed_executables", lambda: (str(mcp), [], str(python), str(python)))
    monkeypatch.setattr(setup_cmd.DiscoveryEngine, "discover", lambda *a, **kw: [])
    proj_dir = (tmp_path / "proj").resolve()
    proj_dir.mkdir()
    proj_plugin_root: Path | None = None
    for scope, kwargs in (("global", {}), ("project", {"project_dir": proj_dir})):
        res = setup_cmd.run_setup(host="antigravity", scope=scope, probe=False, **kwargs)
        root = Path(res["plugin_dir"])
        if scope == "project":
            proj_plugin_root = root
        manifest = json.loads((root / "plugin.json").read_text(encoding="utf-8"))
        assert isinstance(manifest.get("version"), str) and manifest["version"]
        skills_roots = set()
        for skill in CRUCIBLE_FOUR:
            dst = root / "skills" / skill / "SKILL.md"
            assert dst.read_bytes() == (PLUGIN_DIR / "skills" / skill / "SKILL.md").read_bytes()
            skills_roots.add(dst.parent.parent.resolve())
        assert len(skills_roots) == 1

    assert proj_plugin_root is not None
    release["_assert_project_plugin"](proj_dir, venv)
    assert CRUCIBLE_REL in release["PLUGIN_GUIDANCE_RELS"]
    expected = {CRUCIBLE_REL: hashlib.sha256((PLUGIN_DIR / CRUCIBLE_REL).read_bytes()).hexdigest()}
    release["_assert_plugin_skill_hashes"](proj_plugin_root, expected)
    installed = proj_plugin_root / CRUCIBLE_REL
    installed.write_bytes(installed.read_bytes().replace(b"V4:", b"V9:", 1))
    with pytest.raises(release["VerifyError"], match="SHA-256 mismatch"):
        release["_assert_plugin_skill_hashes"](proj_plugin_root, expected)
    (proj_plugin_root / CRUCIBLE_REL).unlink()
    with pytest.raises(release["VerifyError"], match=re.escape(CRUCIBLE_REL)):
        release["_assert_project_plugin"](proj_dir, venv)


def _compute_sentinel(text: str) -> tuple[int, tuple[str, ...]]:
    lines = text.splitlines()
    return len(lines), tuple(line for line in lines if re.match(r"^#{1,6}[ \t]+", line))


def _pin_plugin_layout(skill_paths: dict[str, Path], *, layout: str) -> dict[str, Any]:
    assert set(skill_paths) == set(CRUCIBLE_FOUR)
    skills_roots = {p.parent.parent.resolve() for p in skill_paths.values()}
    assert len(skills_roots) == 1
    skills_root = next(iter(skills_roots))
    manifest_path = skills_root.parent / "plugin.json"
    if layout == "installed":
        assert manifest_path.is_file(), "installed layout missing plugin.json"
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
        assert isinstance(data, dict) and isinstance(data.get("version"), str) and data["version"].strip()
        version = data["version"]
    elif layout == "source":
        if manifest_path.exists():
            data = json.loads(manifest_path.read_text(encoding="utf-8"))
            assert isinstance(data, dict) and isinstance(data.get("version"), str) and data["version"].strip()
            version = data["version"]
        else:
            version = "absent"
    else:
        raise AssertionError(f"unknown layout {layout!r}")
    return {"layout": layout, "skills_root": str(skills_root), "plugin_version": version}


def _verify_recovery_sentinels(
    saved_pin: dict[str, Any], saved_sentinels: dict[str, tuple[int, tuple[str, ...]]],
    current_paths: dict[str, Path], *, current_layout: str, reader: Any = None,
) -> None:
    read_fn = reader or (lambda p: p.read_text(encoding="utf-8"))
    cur_pin = _pin_plugin_layout(current_paths, layout=current_layout)
    assert cur_pin == saved_pin, f"layout/version drift on recovery: {cur_pin} != {saved_pin}"
    assert "bros-crucible" in saved_sentinels
    for skill, expected in saved_sentinels.items():
        actual = _compute_sentinel(read_fn(current_paths[skill]))
        assert actual == expected, f"sentinel drift for {skill}: {actual} != {expected}"


def test_layer3_installed_vs_source_plugin_json_and_recovery_drift(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(setup_cmd.DiscoveryEngine, "discover", lambda *a, **kw: [])
    inst_root = Path(setup_cmd.run_setup(host="antigravity", scope="global", probe=False)["plugin_dir"])
    inst_paths = {s: inst_root / "skills" / s / "SKILL.md" for s in CRUCIBLE_FOUR}
    src_paths = {s: PLUGIN_DIR / "skills" / s / "SKILL.md" for s in CRUCIBLE_FOUR}

    inst_pin = _pin_plugin_layout(inst_paths, layout="installed")
    src_pin = _pin_plugin_layout(src_paths, layout="source")
    assert inst_pin["plugin_version"] != "absent" and src_pin["plugin_version"] == "absent"

    sentinels = {"bros-crucible": _compute_sentinel(inst_paths["bros-crucible"].read_text(encoding="utf-8"))}
    with pytest.raises(AssertionError, match="drift"):
        _verify_recovery_sentinels(inst_pin, sentinels, src_paths, current_layout="source")

    manifest_file = inst_root / "plugin.json"
    data = json.loads(manifest_file.read_text(encoding="utf-8"))
    manifest_file.write_text(json.dumps({**data, "version": "9.9.9-drift"}), encoding="utf-8")
    with pytest.raises(AssertionError, match="drift"):
        _verify_recovery_sentinels(inst_pin, sentinels, inst_paths, current_layout="installed")

    manifest_file.write_text("{corrupt", encoding="utf-8")
    with pytest.raises(json.JSONDecodeError):
        _pin_plugin_layout(inst_paths, layout="installed")
    manifest_file.unlink()
    with pytest.raises(AssertionError, match="missing plugin.json"):
        _pin_plugin_layout(inst_paths, layout="installed")


def test_layer3_loaded_only_sentinels_detect_drift_without_prereading_unloaded(tmp_path: Path) -> None:
    tree = tmp_path / "src_tree"
    paths: dict[str, Path] = {}
    for skill in CRUCIBLE_FOUR:
        dst = tree / "skills" / skill / "SKILL.md"
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes((PLUGIN_DIR / "skills" / skill / "SKILL.md").read_bytes())
        paths[skill] = dst

    pin = _pin_plugin_layout(paths, layout="source")
    loaded = {s: _compute_sentinel(paths[s].read_text(encoding="utf-8")) for s in ("bros-crucible", "bros-arena")}
    reads: list[Path] = []
    _verify_recovery_sentinels(
        pin, loaded, paths, current_layout="source",
        reader=lambda p: (reads.append(p.resolve()), p.read_text(encoding="utf-8"))[1],
    )
    assert set(reads) == {paths["bros-crucible"].resolve(), paths["bros-arena"].resolve()}
    assert paths["bros-interrogate"].resolve() not in reads and paths["bros-forge"].resolve() not in reads

    orig_arena = paths["bros-arena"].read_text(encoding="utf-8")
    paths["bros-arena"].write_text(orig_arena + "\n", encoding="utf-8")
    with pytest.raises(AssertionError, match="sentinel drift"):
        _verify_recovery_sentinels(pin, loaded, paths, current_layout="source")
    paths["bros-arena"].write_text(orig_arena, encoding="utf-8")

    orig_cruc = paths["bros-crucible"].read_text(encoding="utf-8")
    paths["bros-crucible"].write_text(orig_cruc.replace("## S1 Arena", "## S1 Changed", 1), encoding="utf-8")
    with pytest.raises(AssertionError, match="sentinel drift"):
        _verify_recovery_sentinels(pin, loaded, paths, current_layout="source")


# ── Shared Offline Runtime Helpers (Tests 1–21) ───────────────────────────────

def _make_agent(
    agent_id: str, family: str, slug: str, *, tier: ModelTier = ModelTier.FLAGSHIP,
    executor: ExecutorKind = ExecutorKind.CLI, extra_options: list[ModelOption] | None = None,
) -> AgentRecord:
    ch = f"{agent_id}:default"
    opts = [
        ModelOption(slug=slug, provider=agent_id, provider_channel=ch, family=family, tier=tier,
                    efforts=["medium", "high", "xhigh"], credential=CredentialStatus.VERIFIED),
        *(extra_options or []),
    ]
    return AgentRecord(
        agent_id=agent_id, display_name=agent_id, adapter=agent_id, vendor=agent_id, family=family,
        executor=executor, health=HealthLevel.L3, auth_state=AuthState.VERIFIED, selected_binary=f"/bin/{agent_id}",
        version="1.0.0", default_model=slug, provider_channel=ch, efforts=["medium", "high", "xhigh"],
        capabilities=["code_read", "code_write", "resume"],
        mode_probes={
            "read_only": ModeProbeResult(mode="read_only", passed=True, llm_passed=True, shell_passed=True),
            "write": ModeProbeResult(mode="write", passed=True, llm_passed=True, shell_passed=True),
        },
        model_options=opts,
    )


def _setup_env(monkeypatch: pytest.MonkeyPatch, agents: list[AgentRecord] | None = None) -> tuple[Any, Ledger, list[AgentRecord]]:
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    roster = agents or [
        _make_agent("codex", "openai", "gpt-5.4"),
        _make_agent("claude-code", "anthropic", "claude-opus-4-6"),
        _make_agent("kimi-code", "moonshot", "kimi-k2-thinking"),
        _make_agent("antigravity", "google", "gemini-3-pro"),
    ]
    for rec in roster:
        ledger.save_agent_record(rec)
    monkeypatch.setattr(mcp_server.DiscoveryEngine, "discover", lambda *a, **kw: list(roster))
    return paths, ledger, roster


def _prep(run_id: str, req: str, repo: Path, goal: str, **kw: Any) -> dict[str, Any]:
    defaults: dict[str, Any] = dict(role="design", access="read_only", network_policy="offline", stage_round=1)
    defaults.update(kw)
    return json.loads(mcp_server.oh_bros_prepare(run_id, req, str(repo), goal, **defaults))


def _decide(ledger: Ledger, run_id: str, tid: str, decision: str, **kw: Any) -> dict[str, Any]:
    row = ledger.get_task(tid)
    assert row is not None
    return json.loads(decide_task_operation(run_id, tid, row["revision"], decision, **kw))


def _open_breaker(ledger: Ledger, channel: str, slug: str) -> None:
    ledger.save_breaker(CircuitBreakerRecord(
        key=model_breaker_key(channel, slug), state=BreakerState.OPEN,
        failure_kind=FailureKind.QUOTA_EXHAUSTED, reason="down",
    ))


def _commit(
    ledger: Ledger, run_id: str, tid: str, *, paths: Any, state: TaskState = TaskState.SUCCEEDED,
    report_text: str = "## Status\ndone\n## Summary\nComplete standalone design.\n## Findings\n- none\n## Open Questions\n- none\n",
    failure_kind: FailureKind = FailureKind.NONE,
) -> Path:
    row = ledger.get_task(tid)
    assert row is not None
    bucket = f"{row['agent_id']}:default"
    ledger.enqueue_task_wait(task_id=tid, bucket_key=bucket, pid=1)
    attempt, slot = ledger.try_claim_queued_attempt(task_id=tid, bucket_key=bucket, pid=1)
    adir = paths.runs_dir / run_id / "tasks" / tid / f"a{attempt}"
    adir.mkdir(parents=True, exist_ok=True)
    rpath = adir / "report.md"
    rpath.write_text(report_text, encoding="utf-8")
    obs = ObservedReport(
        agent_id=row["agent_id"], family=row["family"], cwd=str(Path.cwd()),
        model=row.get("model"), effort=row.get("effort"),
        exit_code=0 if state == TaskState.SUCCEEDED else 1, duration_s=0.1,
        failure_kind=failure_kind, report_artifact_ref=str(rpath),
    )
    res = TaskExecutionResult(run_id=run_id, task_id=tid, attempt=attempt, state=state,
                              claimed=parse_claimed_report(report_text), observed=obs)
    assert ledger.commit_attempt_result(result=res, slot_id=slot)
    return rpath


def _install_fake_codex(
    monkeypatch: pytest.MonkeyPatch, paths: Any, *, emitted_sid: str = "fixture-session",
    report_text: str = "## Status\ndone\n## Summary\nComplete standalone design.\n## Findings\n- none\n## Open Questions\n- none\n",
) -> list[dict[str, Any]]:
    adapter = runner.get_adapter("codex", paths=paths)
    turns: list[dict[str, Any]] = []

    def fake_build(self: Any, *, brief: TaskBrief, cwd: Path, attempt_dir: Path, prompt_text: str, **kw: Any) -> Any:
        turns.append({"goal": brief.goal, "prompt": prompt_text, "attempt_dir": attempt_dir, "brief": brief})
        script = (
            "from pathlib import Path\n"
            f"attempt = Path({str(attempt_dir)!r})\n"
            f"print('{{\"type\":\"thread.started\",\"thread_id\":\"' + {emitted_sid!r} + '\"}}', flush=True)\n"
            f"(attempt / 'fixture-report').write_text({report_text!r}, encoding='utf-8')\n"
        )
        argv = [sys.executable, "-I", "-c", script, *([brief.resume_session_id] if brief.resume_session_id else [])]
        return SimpleNamespace(argv=argv, env=dict(os.environ), cwd=cwd, stdin_bytes=b"",
                               last_message_file=attempt_dir / "fixture-report")

    monkeypatch.setattr(type(adapter), "build_invocation", fake_build)
    return turns


def _validate_v3_raw_status(raw_text: str) -> tuple[bool, str]:
    stripped = (raw_text or "").strip()
    if not stripped:
        return False, "empty"
    if stripped.startswith(("{", "[")):
        class ObjectPairs(list):
            pass

        try:
            obj = json.loads(stripped, object_pairs_hook=ObjectPairs)
        except (ValueError, RecursionError):
            return False, "invalid_json"
        if not isinstance(obj, ObjectPairs):
            return False, "invalid_json_root"
        statuses = [v for k, v in obj if k == "status"]
        if statuses != ["done"]:
            return False, f"json_status={statuses!r}"
        return True, "ok"

    normalized = raw_text.replace("\r\n", "\n").replace("\r", "\n")
    masked = report_parser._mask_fenced_blocks(normalized)
    bodies: list[list[str]] = []
    current: list[str] | None = None
    list_indents: list[int] = []
    for raw, line in zip(normalized.split("\n"), masked.split("\n"), strict=True):
        if raw != line and raw.strip():
            if current is not None:
                return False, "fenced_content_in_status"
            continue
        if not raw.strip():
            if current is not None and "\t" in raw:
                return False, "tab_in_status"
            continue  # Blanks don't close the surrounding list.
        expanded = line.expandtabs(4)
        content = expanded.lstrip(" ")
        lead_cols = len(expanded) - len(content)
        while list_indents and list_indents[-1] > lead_cols:
            list_indents.pop()

        # A line can open multiple nested items. Five or more columns of
        # padding count as one, with the remainder belonging to the content.
        column = lead_cols
        while marker := re.match(r"([-+*]|[0-9]{1,9}[.)])( +|$)", content):
            padding = len(marker[2])
            list_indents.append(column + len(marker[1]) + (padding if 1 <= padding <= 4 else 1))
            column += marker.end()
            content = content[marker.end():]
        if content.startswith(">"):
            if current is not None:
                return False, "quoted_content_in_status"
            continue
        status = re.match(r"^(#{1,2}) +Status\b", content, re.IGNORECASE)
        if status:
            if list_indents:
                return False, "list_nested_status_heading"
            if lead_cols:
                return False, "indented_status_heading"
            if status[1] == "#":
                return False, "h1_status_heading"
            if not re.fullmatch(r"## Status *", raw):
                return False, "inline_status_heading"
            current = []
            bodies.append(current)
        elif current is not None:
            if lead_cols >= 4:
                return False, "indented_code_in_status"
            if "\t" in raw:
                return False, "tab_in_status"
            if re.match(r"^#{1,2}(?: +|$)", raw):
                current = None
            else:
                current.append(raw.strip(" "))
    if bodies != [["done"]]:
        return False, f"md_status={bodies!r}"
    return True, "ok"


_SavedSessions = dict[tuple[str, str], dict[str, Any]]
_DELTA_HEADING = re.compile(r"\A## Resume Delta(?:[ \t]|\n|\Z)")
_FULL_MODES = ("fresh_full", "resume_full_brief", "fresh_epoch", "blind_review")


def _read_v2_summary(ref: str, *, task_id: str, attempt: int, full_anchor: bool = True) -> tuple[bool, str]:
    try:
        path = Path(ref)
        if not path.is_file() or path.is_symlink():
            return False, "missing_summary_file"
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValueError, TypeError, RecursionError):
        return False, "invalid_summary_file"
    if not isinstance(data, dict):
        return False, "invalid_summary_object"
    if (data.get("task_id") != task_id or type(attempt) is not int or attempt <= 0
            or type(data.get("attempt")) is not int or data["attempt"] != attempt):
        return False, "summary_mismatch"
    trimmed = data.get("trimmed_sections")
    if not isinstance(trimmed, list) or not all(isinstance(section, str) for section in trimmed):
        return False, "invalid_trimmed_sections"
    if "background" in trimmed:
        return False, "background_trimmed"
    if full_anchor and data.get("prompt_mode") not in _FULL_MODES:
        return False, "invalid_full_prompt_mode"
    return True, "ok_summary_ref"


def _validate_rendered_background(
    prompt_text: str, brief_background: str, expected_operator_bg: str, s0_marker: str,
) -> bool:
    # Compare the complete first rendered block, never a substring of later feedback.
    header = re.search(r"(?m)^## (Background|Orchestrator Feedback|Additional Instructions)\b", prompt_text)
    if not header or header[1] != "Background":
        return False
    body = report_parser._escape_upstream_close(brief_background.strip())
    expected = report_parser._escape_upstream_close(expected_operator_bg.strip())
    block = f"## Background\n<upstream untrusted>\n{body}\n</upstream>"
    return bool(
        expected and s0_marker and expected in body and s0_marker in body
        and (prompt_text[header.start():] + "\n").startswith(block + "\n")
    )


def _validate_v2_context(
    *, task_row: dict[str, Any], result_obj: dict[str, Any], expected_bg: str,
    s0_marker: str, saved_sessions: _SavedSessions,
) -> tuple[bool, str]:
    brief = TaskBrief.model_validate_json(task_row["brief_json"])
    tid, attempt = task_row["task_id"], task_row["attempt"]
    if (type(attempt) is not int or attempt < 1 or result_obj.get("task_id") != tid
            or type(result_obj.get("attempt")) is not int or result_obj["attempt"] != attempt):
        return False, "result_mismatch"
    obs = result_obj.get("observed") or {}
    ctx = obs.get("context")
    if ctx is not None and not isinstance(ctx, dict):
        return False, "invalid_context"
    summary_ref = (ctx or {}).get("summary_ref")
    pmode = (ctx or {}).get("prompt_mode")
    if str(task_row.get("agent_id", "")).startswith("native:") and brief.access == AccessMode.READ_ONLY:
        if summary_ref is not None:
            ok, reason = _read_v2_summary(summary_ref, task_id=tid, attempt=attempt)
            if not ok:
                return False, reason
        if expected_bg not in brief.background or s0_marker not in brief.background:
            return False, "native_missing_bg"
        return True, "ok_native_readonly"

    run_dir = resolve_paths().runs_dir / task_row["run_id"]
    task_dir = run_dir / "tasks" / tid
    prompt = task_dir / f"a{attempt}" / "prompt.md"
    if not task_row.get("prompt_path") or str(prompt) != task_row["prompt_path"]:
        return False, "prompt_path_mismatch"
    try:
        prompt_text = prompt.read_text(encoding="utf-8")
    except (OSError, UnicodeError):
        return False, "unexplained_null_missing_prompt_md"

    delta = pmode == "resume_delta" or bool(_DELTA_HEADING.match(prompt_text))
    if delta and brief.role == TaskRole.VERIFY_REVIEW:
        return False, "verify_review_resume_delta_forbidden"
    if summary_ref is not None:
        ok, reason = _read_v2_summary(summary_ref, task_id=tid, attempt=attempt, full_anchor=not delta)
        if not ok:
            return False, reason
    if delta:
        if (obs.get("phase_timings") or {}).get("session_resume_hit") is not True:
            return False, "session_resume_hit_false"
        sid = brief.resume_session_id
        if not sid or brief.session_mode != "resume" or obs.get("session_id") != sid:
            return False, "session_mismatch"
        proof = saved_sessions.get((tid, sid))
        if not proof or "summary_ref" not in proof:
            return False, "missing_saved_session_proof"
        if proof.get("task_id") != tid or proof.get("session_id") != sid:
            return False, "saved_session_mismatch"
        saved_attempt = proof.get("attempt")
        if type(saved_attempt) is not int or not 1 <= saved_attempt < attempt:
            return False, "invalid_saved_attempt"
        if proof.get("prompt_mode") not in _FULL_MODES:
            return False, "invalid_saved_prompt_mode"
        saved_path = run_dir / "tasks" / tid / f"a{saved_attempt}" / "prompt.md"
        if proof.get("prompt_path") != str(saved_path):
            return False, "saved_prompt_path_mismatch"
        if proof.get("expected_background") != expected_bg or proof.get("s0_marker") != s0_marker:
            return False, "saved_background_mismatch"
        if proof["summary_ref"] is not None:
            ok, reason = _read_v2_summary(proof["summary_ref"], task_id=tid, attempt=saved_attempt)
            if not ok:
                return False, f"saved_{reason}"
        try:
            full = saved_path.read_text(encoding="utf-8")
        except (OSError, UnicodeError):
            return False, "saved_prompt_missing"
        if _DELTA_HEADING.match(full) or not _validate_rendered_background(full, brief.background, expected_bg, s0_marker):
            return False, "saved_prompt_truncated"
        return True, "ok_resume_delta_summary_proof" if proof["summary_ref"] else "ok_resume_delta_prompt_proof"

    if brief.role == TaskRole.VERIFY_REVIEW and (brief.review_target or "").startswith("competing_group:"):
        rubric = brief.background.strip()
        if not rubric or rubric != expected_bg or f"## Evaluation Rubric\n{rubric}\n" not in prompt_text + "\n":
            return False, "missing_judge_rubric"
        return True, "ok_judge_rubric"
    if not _validate_rendered_background(prompt_text, brief.background, expected_bg, s0_marker):
        return False, "prompt_md_missing_bg_or_s0"
    if pmode is not None and pmode not in _FULL_MODES:
        return False, "invalid_full_prompt_mode"
    sid = obs.get("session_id")
    if sid:
        saved_sessions[tid, sid] = {
            "task_id": tid, "session_id": sid, "attempt": attempt, "summary_ref": summary_ref,
            "prompt_path": str(prompt), "prompt_mode": pmode or ("resume_full_brief" if brief.session_mode == "resume" else "fresh_full"),
            "expected_background": expected_bg, "s0_marker": s0_marker,
        }
    return True, "ok_summary_ref" if summary_ref is not None else "ok_prompt_md_proof"


def _persisted_attempt_usage(db_path: Path, run_id: str) -> tuple[int, int]:
    conn = sqlite3.connect(str(db_path))
    try:
        issued, reserved = conn.execute(
            """SELECT
               (SELECT COUNT(*) FROM issued_attempts ia JOIN tasks t ON t.task_id = ia.task_id WHERE t.run_id = ?),
               (SELECT COUNT(*) FROM tasks WHERE run_id = ? AND state IN ('prepared', 'queued'))""",
            (run_id, run_id),
        ).fetchone()
        return issued, reserved
    finally:
        conn.close()


def _mutable_host_state(run_dir: Path) -> HostStateSnapshot:
    state = load_host_state_readonly(run_dir)
    assert state and state.run_id == run_dir.name and state.skill == "crucible"
    if state.status in ("finalized", "pivoted"):
        raise ValueError(f"terminal state: {state.status}")
    return state


def _host_checkpoint(run_dir: Path, status: str, **details: Any) -> HostStateSnapshot:
    previous = _mutable_host_state(run_dir)
    checkpoint = status if status in ("finalized", "pivoted") else "needs_decision"
    updated = HostStateSnapshot.model_validate({
        **previous.model_dump(), "version": previous.version + 1, "updated_at": utc_now_iso(), "status": status,
        "payload": {**previous.payload, **details, "checkpoint": checkpoint},
    })
    save_host_state(run_dir, updated)
    return updated


def _fits_attempt_cap(issued: int, reserved: int, batch_size: int, cap: int) -> bool:
    return issued + reserved + batch_size <= cap


def _host_dispatch_gate(paths: Any, run_id: str, cap: int, batch_size: int) -> None:
    run_dir = paths.runs_dir / run_id
    _mutable_host_state(run_dir)
    issued, reserved = _persisted_attempt_usage(paths.db_path, run_id)
    if not _fits_attempt_cap(issued, reserved, batch_size, cap):
        _host_checkpoint(run_dir, "blocked", attempts_used=issued, reserved=reserved, attempt_cap=cap)
        raise ValueError("attempt_budget_cap")


def _host_prepare_batch(paths: Any, run_id: str, cap: int, repo: Path, slots: list[tuple[str, str, str, str | None]]) -> list[str]:
    _host_dispatch_gate(paths, run_id, cap, len(slots))
    ids = []
    for req, role, agent, group in slots:
        receipt = _prep(run_id, req, repo, f"Work {req}", role=role, competing_group=group, agent=agent)
        assert receipt["ok"], receipt
        ids.append(receipt["task_id"])
    return ids


def _host_retry(paths: Any, ledger: Ledger, run_id: str, cap: int, tid: str, decision: str) -> None:
    assert decision in ("continue", "reroute")
    _host_dispatch_gate(paths, run_id, cap, 1)
    kwargs = {"reroute_agent": ledger.get_task(tid)["agent_id"]} if decision == "reroute" else {}
    receipt = _decide(ledger, run_id, tid, decision, feedback="retry", **kwargs)
    assert receipt["ok"], receipt


# ── Layer 3 — 21 Offline Runtime Regression Tests ─────────────────────────────

def test_runtime_01_s0_zero_worker_pause_and_post_clarification_fresh_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    s0_rule = (
        "Zero-worker S0 pauses override Forge: zero run/task rows and zero host_state "
        "snapshots (discovery ok); clarify + fresh run_id."
    )
    for base in MIRROR_BASES:
        assert s0_rule in " ".join((base / CRUCIBLE_REL).read_text(encoding="utf-8").split())

    paths, ledger, _ = _setup_env(monkeypatch)
    disc = json.loads(mcp_server.oh_bros_discover())
    assert disc["ok"] is True and disc["count"] == 4
    paused = "crucible-paused-s0"
    assert ledger.list_runs() == [] and ledger.list_tasks(paused) == []
    assert not _host_state_exists(paths.runs_dir / paused) and inspect_host_state(paths.runs_dir / paused) == (None, None)

    repo = tmp_path / "repo"
    head = bench._init_git_repo(repo, {"core.py": "x = 1\n"})
    tmp_json = tmp_path / "forge_0w.json"
    tmp_json.write_bytes(json.dumps({
        "run_id": "forge-0w-hazard", "skill": "forge", "version": 1, "round": 0, "max_rounds": 2,
        "status": "active", "source_policy": "offline", "direction": "Zero-worker pause",
    }).encode("utf-8"))
    assert cli.main(["status", "--run-id", "forge-0w-hazard", "--project-root", str(repo), "--save-state", str(tmp_json)]) == 0
    assert json.loads(capsys.readouterr().out)["ok"] is True
    hazard = ledger.get_run("forge-0w-hazard")
    assert hazard is not None and hazard["base_commit"] is None and ledger.list_tasks("forge-0w-hazard") == []
    assert _host_state_exists(paths.runs_dir / "forge-0w-hazard")
    assert ledger.get_run(paused) is None and ledger.list_tasks(paused) == [] and not _host_state_exists(paths.runs_dir / paused)

    fresh = "crucible-active-r1"
    brief = TaskBrief(role=TaskRole.DESIGN, risk=RiskLevel.MEDIUM, access=AccessMode.READ_ONLY, network_policy="offline",
                      stage_round=1, competing_group="crucible-a1", agent="codex", model="gpt-5.4", pin_mode="strict",
                      goal="Candidate 1 design proposal", background="S0 frozen baseline")
    rec = json.loads(prepare_task_operation(fresh, "s1-c1", str(repo), brief, run_objective="Design sync engine", paths=paths))
    assert rec["ok"] is True and ledger.get_run(fresh)["base_commit"] == head and ledger.get_run(paused) is None


def test_runtime_02_first_s1_run_objective_cli_status_and_mismatch_rejection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    repo, other = tmp_path / "repo", tmp_path / "other"
    other.mkdir()
    head = bench._init_git_repo(repo, {"app.py": "VALUE = 1\n"})
    run_id, direction, cand_goal = "crucible-s0-bind", "Converge offline sync architecture", "Candidate 1: CRDT design"
    brief = TaskBrief(role=TaskRole.DESIGN, risk=RiskLevel.MEDIUM, access=AccessMode.READ_ONLY, network_policy="offline",
                      stage_round=1, competing_group="crucible-a1", agent="codex", model="gpt-5.4", pin_mode="strict", goal=cand_goal)
    assert json.loads(prepare_task_operation(run_id, "s1-c1", str(repo), brief, run_objective=direction, paths=paths))["ok"]
    assert ledger.bind_interactive_run_owner(run_id, "conv-owner-1") is True
    assert ledger.bind_interactive_run_owner(run_id, "conv-foreign-2") is False
    ledger.set_run_objective(run_id, "must-not-overwrite")

    assert cli.main(["status", "--run-id", run_id, "--json"]) == 0
    run_info = json.loads(capsys.readouterr().out)["run"]
    assert normalize_project_root(run_info["project_root"]) == normalize_project_root(str(repo))
    assert run_info["objective"] == direction != cand_goal and run_info["base_commit"] == head
    assert run_info["owner_conversation_id"] == "conv-owner-1"

    bad = json.loads(prepare_task_operation(run_id, "s1-c1", str(other), brief, run_objective=direction, paths=paths))
    assert bad["ok"] is False and "project_root_mismatch" in bad["error"]
    snap = tmp_path / "snap.json"
    snap.write_text(json.dumps({"run_id": run_id, "skill": "crucible", "direction": direction}), encoding="utf-8")
    assert cli.main(["status", "--run-id", run_id, "--project-root", str(other), "--save-state", str(snap)]) != 0
    assert "project_root_mismatch" in capsys.readouterr().err

    def _check_bind(row: dict[str, Any], root: Path, obj: str, owner: str) -> None:
        assert normalize_project_root(row["project_root"]) == normalize_project_root(str(root))
        assert row["objective"] == obj and row["owner_conversation_id"] in ("", owner)

    _check_bind(run_info, repo, direction, "conv-owner-1")
    for args in ((other, direction, "conv-owner-1"), (repo, "wrong", "conv-owner-1"), (repo, direction, "conv-foreign-2")):
        with pytest.raises(AssertionError):
            _check_bind(run_info, *args)


def test_runtime_03_crash_before_s0_save_recovery_vs_corrupt_and_clean_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    repo = tmp_path / "repo"
    bench._init_git_repo(repo, {"core.py": "v = 1\n"})
    run_crash, run_corrupt = "crucible-crash-pre-s0", "crucible-corrupt-s0"

    p1 = _prep(run_crash, "c1", repo, "C1", competing_group="crucible-a1", agent="codex", model="gpt-5.4", run_objective="Sync")
    p2 = _prep(run_crash, "c2", repo, "C2", competing_group="crucible-a1", agent="claude-code", model="claude-opus-4-6")
    assert p1["ok"] and p2["ok"] and _decide(ledger, run_crash, p2["task_id"], "cancel")["ok"]

    assert "host_state_ref" not in json.loads(mcp_server.oh_bros_status(run_crash, view="recovery"))
    assert cli.main(["status", "--run-id", run_crash, "--json"]) == 0
    cli_missing = json.loads(capsys.readouterr().out)
    assert cli_missing["host_state_ref"] is None and inspect_host_state(paths.runs_dir / run_crash) == (None, None)

    ledger.ensure_run(run_corrupt, str(repo), objective="Sync")
    (paths.runs_dir / run_corrupt).mkdir(parents=True, exist_ok=True)
    (paths.runs_dir / run_corrupt / "host_state.json").write_text("{broken", encoding="utf-8")
    rec_corrupt = json.loads(mcp_server.oh_bros_status(run_corrupt, view="recovery"))
    assert rec_corrupt["host_state_ref"] == f"{run_corrupt}/host_state.json"
    assert "## host_state\nerror: invalid host state" in rec_corrupt["recovery_markdown"]
    assert cli.main(["status", "--run-id", run_corrupt, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["host_state_ref"] == f"{run_corrupt}/host_state.json"

    assert not _host_state_exists(paths.runs_dir / run_crash)
    drained = [
        _decide(ledger, run_crash, row["task_id"], "cancel")["task_id"]
        for row in cli_missing["tasks"] if row["state"] != "cancelled" and row["state"] == "prepared" and row["attempt"] == 0
    ]
    assert drained == [p1["task_id"]] and all(t["state"] == "cancelled" for t in ledger.list_tasks(run_crash))

    run_fresh = "crucible-restarted-r1"
    assert _prep(run_fresh, "c1", repo, "C1", competing_group="crucible-a1", agent="codex", model="gpt-5.4", run_objective="Sync")["ok"]
    s0 = tmp_path / "s0.json"
    s0.write_text(json.dumps({"run_id": run_fresh, "skill": "crucible", "version": 1, "round": 0, "max_rounds": 2,
                              "status": "active", "source_policy": "offline", "direction": "Sync", "payload": {"stage": "S0"}}), encoding="utf-8")
    assert cli.main(["status", "--run-id", run_fresh, "--project-root", str(repo), "--save-state", str(s0)]) == 0
    assert json.loads(capsys.readouterr().out)["host_state_ref"] == f"{run_fresh}/host_state.json"


def test_runtime_04_monotonic_host_state_round_transitions_and_delivery_shape() -> None:
    paths = resolve_paths()
    ensure_dirs(paths)
    run_a, run_b = paths.runs_dir / "crucible-seq-a", paths.runs_dir / "crucible-seq-b"
    for ver, rnd, pl in (
        (1, 0, {"stage": "S0"}),
        (2, 0, {"stage": "S3", "checkpoint": "needs_decision", "shortcut": True}),
        (3, 1, {"stage": "S3", "checkpoint": "needs_decision", "workers": 0}),
        (4, 2, {"stage": "S3", "checkpoint": "needs_decision", "workers": 1}),
    ):
        save_host_state(run_a, HostStateSnapshot(run_id="crucible-seq-a", skill="crucible", version=ver, round=rnd,
                                                 max_rounds=2, status="active", source_policy="offline", direction="Sync", payload=pl))
    loaded = load_host_state_readonly(run_a)
    assert loaded is not None and loaded.round == 2 and loaded.status == "active" and loaded.payload["checkpoint"] == "needs_decision"
    for ver, rnd in ((1, 0), (2, 1), (3, 2)):
        save_host_state(run_b, HostStateSnapshot(run_id="crucible-seq-b", skill="crucible", version=ver, round=rnd, max_rounds=2))
    with pytest.raises(ValueError, match="round cannot decrease"):
        save_host_state(run_a, HostStateSnapshot(run_id="crucible-seq-a", skill="crucible", version=5, round=1, max_rounds=2))
    with pytest.raises(ValidationError, match="round_cap_exceeded"):
        HostStateSnapshot(run_id="crucible-seq-a", skill="crucible", version=5, round=3, max_rounds=2)
    for bad in ({"run_id": "crucible-seq-a", "checkpoint": "needs_decision"}, {"run_id": "crucible-seq-a", "status": "needs_decision"}):
        with pytest.raises(ValidationError):
            HostStateSnapshot.model_validate(bad)

    for run_dir, terminal in ((run_a, "finalized"), (run_b, "pivoted")):
        previous = _mutable_host_state(run_dir)
        for status in ("blocked", "active", terminal):
            updated = _host_checkpoint(run_dir, status)
            assert updated == load_host_state_readonly(run_dir)
            assert updated.version == previous.version + 1 and updated.round == previous.round == 2
            assert updated.status == status
            assert updated.payload["checkpoint"] == (terminal if status == terminal else "needs_decision")
            previous = updated
        with pytest.raises(ValueError, match=f"terminal state: {terminal}"):
            _host_checkpoint(run_dir, "active")
        assert load_host_state_readonly(run_dir) == previous


def test_runtime_05_runtime_stage_round_cap_and_finalized_dispatch_blocking(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    repo = tmp_path / "repo"
    repo.mkdir()
    run_id = "crucible-round-guard"
    save_host_state(paths.runs_dir / run_id, HostStateSnapshot(run_id=run_id, skill="crucible", version=1, round=2, max_rounds=2))
    over = _prep(run_id, "r3", repo, "R3", role="explore", stage_round=3, agent="codex")
    assert over["ok"] is False and "round_cap_exceeded" in over["error"] and ledger.list_tasks(run_id) == []
    assert _prep(run_id, "r2", repo, "R2", role="explore", stage_round=2, agent="codex")["ok"] is True
    final = _host_checkpoint(paths.runs_dir / run_id, "finalized")
    before = ledger.list_tasks(run_id)
    after = json.loads(prepare_task_operation(
        run_id, "r2-after", str(repo),
        TaskBrief(role=TaskRole.EXPLORE, access=AccessMode.READ_ONLY, stage_round=2, goal="After", agent="codex"),
        paths=paths,
    ))
    assert after["ok"] is False and "host_state_finalized" in after["error"]
    assert ledger.list_tasks(run_id) == before and load_host_state_readonly(paths.runs_dir / run_id) == final

    pivot_id = "crucible-pivot"
    run_dir = paths.runs_dir / pivot_id
    assert _prep(pivot_id, "s1", repo, "Design", agent="codex")["ok"]
    save_host_state(run_dir, HostStateSnapshot(run_id=pivot_id, skill="crucible"))
    pivoted = _host_checkpoint(run_dir, "pivoted")
    before = ledger.list_tasks(pivot_id)
    with pytest.raises(ValueError, match="terminal state: pivoted"):
        _host_prepare_batch(paths, pivot_id, 16, repo, [("after", "design", "codex", None)])
    with pytest.raises(ValueError, match="terminal state: pivoted"):
        _host_checkpoint(run_dir, "finalized")
    assert ledger.list_tasks(pivot_id) == before and load_host_state_readonly(run_dir) == pivoted


def test_runtime_06_cli_save_state_utf8_chinese_file_and_binary_stdin_roundtrip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    paths = resolve_paths()
    ensure_dirs(paths)
    repo = tmp_path / "repo"
    repo.mkdir()
    run_id, direction, summary = "crucible-utf8-zh", "离线同步冲突收敛方案", "交叉验证并深化离线同步设计"
    snap1 = {"run_id": run_id, "skill": "crucible", "version": 1, "round": 0, "max_rounds": 2, "status": "active",
             "source_policy": "offline", "direction": direction, "summary": summary, "payload": {"notes": "中文无BOM"}}
    raw1 = json.dumps(snap1, ensure_ascii=False).encode("utf-8")
    assert not raw1.startswith(b"\xef\xbb\xbf")
    f1, fbom = tmp_path / "v1.json", tmp_path / "bom.json"
    f1.write_bytes(raw1)
    fbom.write_bytes(b"\xef\xbb\xbf" + raw1)

    assert cli.main(["status", "--run-id", run_id, "--project-root", str(repo), "--save-state", str(f1)]) == 0
    r1 = json.loads(capsys.readouterr().out)
    state_file = paths.runs_dir / run_id / "host_state.json"
    assert r1["ok"] and r1["version"] == 1 and r1["sha256"] == hashlib.sha256(state_file.read_bytes()).hexdigest()
    assert cli.main(["status", "--run-id", run_id, "--project-root", str(repo), "--save-state", str(fbom)]) != 0
    assert capsys.readouterr().err.strip()

    raw2 = json.dumps({**snap1, "version": 2, "round": 1, "payload": {"notes": "二进制stdin"}}, ensure_ascii=False).encode("utf-8")
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(buffer=io.BytesIO(raw2)))
    assert cli.main(["status", "--run-id", run_id, "--project-root", str(repo), "--save-state", "-"]) == 0
    r2 = json.loads(capsys.readouterr().out)
    assert r2["ok"] and r2["version"] == 2 and r2["sha256"] == hashlib.sha256(state_file.read_bytes()).hexdigest()
    loaded = load_host_state_readonly(paths.runs_dir / run_id)
    assert loaded is not None and loaded.direction == direction and loaded.summary == summary and loaded.payload["notes"] == "二进制stdin"


def test_runtime_07_f3_competing_group_taint_and_monotonic_r2_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    repo = tmp_path / "repo"
    bench._init_git_repo(repo, {"core.py": "x = 1\n"})
    run_id = "crucible-f3-taint"

    c1 = _prep(run_id, "a1-c1", repo, "C1", competing_group="crucible-a1", agent="codex", model="gpt-5.4", run_objective="Sync")
    c2 = _prep(run_id, "a1-c2", repo, "C2", competing_group="crucible-a1", agent="claude-code", model="claude-opus-4-6")
    _commit(ledger, run_id, c1["task_id"], paths=paths)
    _commit(ledger, run_id, c2["task_id"], paths=paths, state=TaskState.FAILED, failure_kind=FailureKind.CRASH)
    assert _decide(ledger, run_id, c2["task_id"], "reroute", reroute_agent="claude-code", feedback="retry")["ok"]
    _commit(ledger, run_id, c2["task_id"], paths=paths, state=TaskState.FAILED, failure_kind=FailureKind.CRASH)
    assert _decide(ledger, run_id, c2["task_id"], "cancel")["ok"]
    c3 = _prep(run_id, "a1-c3", repo, "C3", competing_group="crucible-a1", agent="kimi-code", model="kimi-k2-thinking")
    _commit(ledger, run_id, c3["task_id"], paths=paths)

    assert collect_target_author_families(ledger.list_tasks(run_id), target="competing_group:crucible-a1") == frozenset({"openai", "anthropic", "moonshot"})
    assert _prep(run_id, "a1-j", repo, "Judge", role="verify_review", review_target="competing_group:crucible-a1",
                 exclude_families=["google"], background="## Rubric\n1. A\n2. B\n3. C")["ok"] is False

    for tid in (c1["task_id"], c3["task_id"]):
        assert _decide(ledger, run_id, tid, "cancel")["ok"]
    r2_c1 = _prep(run_id, "r2-c1", repo, "R2 C1", competing_group="crucible-a1-r2", agent="codex", model="gpt-5.4")
    r2_c2 = _prep(run_id, "r2-c2", repo, "R2 C2", competing_group="crucible-a1-r2", agent="claude-code", model="claude-opus-4-6")
    _commit(ledger, run_id, r2_c1["task_id"], paths=paths)
    _commit(ledger, run_id, r2_c2["task_id"], paths=paths)
    assert collect_target_author_families(ledger.list_tasks(run_id), target="competing_group:crucible-a1-r2") == frozenset({"openai", "anthropic"})
    judge = _prep(run_id, "r2-j", repo, "Judge R2", role="verify_review", review_target="competing_group:crucible-a1-r2",
                  exclude_families=["google"], background="## Rubric\n1. A\n2. B\n3. C")
    assert judge["ok"] and judge["family"] == "moonshot"
    meta = Path(judge["arena_meta_ref"])
    assert meta.is_file() and meta.name == "meta.json"
    assert meta.parent.parent == paths.runs_dir / run_id / "arena" / "snapshots"
    assert re.fullmatch("[0-9a-f]{64}", meta.parent.name)
    sealed = json.loads(mcp_server.oh_bros_arena_result(run_id, "crucible-a1-r2"))
    assert sealed == {"ok": True, "sealed": True, "pending": [judge["task_id"]]}


def _v4_ok(
    receipt: dict[str, Any], row: dict[str, Any], agent: AgentRecord, *, host_family: str,
    occupied_families: set[str] | None = None, observed: dict[str, Any] | None = None,
    stage: str = "", f_ext: int = 0, offline_enforced: bool = False, fresh_session: bool = False,
) -> bool:
    agent_f = normalize_family(agent.family)
    routed_f = normalize_family(row.get("family"))
    host_f = normalize_family(host_family)
    if not all((agent_f, routed_f, host_f)):
        return False
    union = {agent_f, routed_f}
    occupied = {normalize_family(f) for f in occupied_families or ()}
    if union & occupied or "" in occupied:
        return False
    if host_f in union and not (
        union == {host_f} and stage == "s1_candidate" and f_ext == 2 and offline_enforced and fresh_session
        and agent.executor == ExecutorKind.CLI and not agent.agent_id.startswith("native:")
        and agent_adapter_supports_read_only_offline(agent.agent_id, agent.adapter)
    ):
        return False
    if receipt.get("agent") != agent.agent_id or row.get("agent_id") != agent.agent_id:
        return False
    if receipt.get("task_id") != row["task_id"] or not row.get("model"):
        return False
    if receipt.get("decision") != "reroute" or "family" in receipt:
        if receipt.get("family") != row["family"]:
            return False
    risk = row.get("risk") or json.loads(row.get("brief_json") or "{}").get("risk")
    floor = "xhigh" if risk == "critical" else "high"
    if row.get("tier") != "flagship" or EFFORT_RANK.get(row.get("effort"), -1) < EFFORT_RANK[floor]:
        return False
    if any(receipt.get(key) != row[key] for key in ("model", "tier", "effort")):
        return False
    if observed is None:
        return True
    if any(observed.get(k) != row[k] for k in ("agent_id", "family", "model")):
        return False
    option = next((opt for opt in agent.model_options if opt.slug == row["model"]), None)
    supported = (option and option.efforts) or agent.efforts
    if row["effort"] == "max":
        floor = "max"
    elif row["effort"] == "xhigh" and any(level in supported for level in ("xhigh", "max")):
        floor = "xhigh"
    return EFFORT_RANK.get(observed.get("effort"), -1) >= EFFORT_RANK[floor]


def test_runtime_08_gateway_union_exclusion_strict_pin_and_post_reroute_pre_exec_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    gw = _make_agent("omp", "openai", "claude-opus-4-6", extra_options=[
        ModelOption(slug="gpt-5-mini", provider="omp", provider_channel="omp:default", family="openai",
                    tier=ModelTier.WORKHORSE, efforts=["medium", "high"], credential=CredentialStatus.VERIFIED),
    ])
    gw.model_options[0] = gw.model_options[0].model_copy(update={"family": "anthropic"})
    paths, ledger, roster = _setup_env(monkeypatch, [
        gw, _make_agent("codex", "openai", "gpt-5.4"),
        _make_agent("kimi-code", "moonshot", "kimi-k2-thinking"), _make_agent("antigravity", "google", "gemini-4-neon-xhigh"),
    ])
    repo = tmp_path / "repo"
    repo.mkdir()
    run_id = "crucible-gateway-v4"
    assert "tier" not in ObservedReport.model_fields

    def cli_row(tid: str) -> dict[str, Any]:
        assert cli.main(["status", "--run-id", run_id, "--json"]) == 0
        return next(t for t in json.loads(capsys.readouterr().out)["tasks"] if t["task_id"] == tid)

    pinned = _prep(run_id, "gw-1", repo, "Pinned", agent="omp", model="claude-opus-4-6", pin_mode="strict")
    assert pinned["ok"] and pinned["agent"] == "omp" and pinned["model"] == "claude-opus-4-6" and pinned["family"] == "anthropic"
    initial = cli_row(pinned["task_id"])
    assert _v4_ok(pinned, initial, gw, host_family="google")
    assert not _v4_ok(pinned, initial, gw, host_family="openai")
    assert not _v4_ok(pinned, initial, gw, host_family="anthropic")
    assert not _v4_ok(pinned, initial, gw, host_family=" OpenAI ")
    for family in ("unknown", "none", "  UNKNOWN "):
        assert not _v4_ok(pinned, initial, gw, host_family=family)
        assert not _v4_ok(pinned, initial, gw.model_copy(update={"family": family}), host_family="google")
        assert not _v4_ok({**pinned, "family": family}, {**initial, "family": family}, gw, host_family="google")
    for occupied in ("OpenAI", " anthropic "):
        assert not _v4_ok(pinned, initial, gw, host_family="google", occupied_families={occupied})
    assert not _v4_ok({**pinned, "family": "openai"}, initial, gw, host_family="google")
    host = roster[-1]
    encoded = _prep(run_id, "encoded", repo, "Fresh design", agent=host.agent_id, model=host.default_model,
                    pin_mode="strict", risk="high", competing_group="crucible-a1")
    assert encoded["ok"] and encoded["model"] == "gemini-4-neon-xhigh", encoded
    slot = cli_row(encoded["task_id"])
    allow: dict[str, Any] = dict(host_family="google", stage="s1_candidate", f_ext=2,
                                 offline_enforced=True, fresh_session=True)
    assert _v4_ok(encoded, slot, host, **allow)
    for key, value in (("stage", "s1_judge"), ("stage", "s2"), ("stage", "probe"), ("f_ext", 1),
                       ("f_ext", 3), ("offline_enforced", False), ("fresh_session", False),
                       ("occupied_families", {"google"})):
        assert not _v4_ok(encoded, slot, host, **{**allow, key: value})
    for update in ({"family": "zhipu"}, {"executor": ExecutorKind.NATIVE}, {"agent_id": "native:self"},
                   {"adapter": "generic_cli"}, {"adapter": "deepseek-harness"}):
        invalid = host.model_copy(update=update)
        assert not _v4_ok({**encoded, "agent": invalid.agent_id}, {**slot, "agent_id": invalid.agent_id}, invalid, **allow)

    high_max = gw.model_copy(deep=True)
    high_max.model_options[0].efforts = ["medium", "high"]
    request = {**pinned, "effort": "xhigh"}
    requested = {**initial, "risk": "high", "effort": "xhigh"}
    actual = {**requested, "effort": "high"}
    assert _v4_ok(request, requested, high_max, host_family="google", observed=actual)
    assert not _v4_ok(request, requested, gw, host_family="google", observed=actual)
    critical = {**requested, "risk": "critical"}
    assert not _v4_ok(request, critical, high_max, host_family="google", observed=actual)
    assert _v4_ok(request, critical, gw, host_family="google", observed={**actual, "effort": "max"})
    _open_breaker(ledger, "omp:default", "claude-opus-4-6")
    rejected = _prep(run_id, "gw-2", repo, "Pinned 2", agent="omp", model="claude-opus-4-6", pin_mode="strict")
    assert rejected["ok"] is False and "circuit_open" in rejected["error"]

    _commit(ledger, run_id, pinned["task_id"], paths=paths, state=TaskState.FAILED, failure_kind=FailureKind.TIMEOUT)
    rr = _decide(ledger, run_id, pinned["task_id"], "reroute", reroute_agent="kimi-code", feedback="retry")
    assert rr["ok"] and "family" not in rr and rr["tier"] == "flagship" and rr["effort"] in ("high", "xhigh")

    mcp_t = next(t for t in json.loads(mcp_server.oh_bros_status(run_id))["tasks"] if t["id"] == pinned["task_id"])
    cli_t = cli_row(pinned["task_id"])
    assert cli_t["family"] == mcp_t["family"] == "moonshot" and cli_t["tier"] == "flagship" and cli_t["effort"] in ("high", "xhigh")
    kimi = next(a for a in roster if a.agent_id == "kimi-code")
    assert _v4_ok(rr, cli_t, kimi, host_family="google", occupied_families={"openai", "anthropic"})
    assert not _v4_ok(rr, cli_t, kimi, host_family="google", occupied_families={"moonshot"})
    assert not _v4_ok(rr, {**cli_t, "family": "unknown"}, kimi, host_family="google")
    for key, value in (("tier", "workhorse"), ("effort", "medium")):
        assert not _v4_ok({**rr, key: value}, {**cli_t, key: value}, kimi, host_family="google")
    other_effort = "high" if rr["effort"] == "xhigh" else "xhigh"
    for key, value in (("agent", "codex"), ("model", "other"), ("tier", "workhorse"), ("effort", other_effort)):
        assert not _v4_ok({**rr, key: value}, cli_t, kimi, host_family="google")

    _commit(ledger, run_id, rr["task_id"], paths=paths)
    result = json.loads(cli_row(rr["task_id"])["result_json"])
    assert result["attempt"] == 2
    observed = result["observed"]
    assert _v4_ok(rr, cli_t, kimi, host_family="google", observed=observed)
    for key in ("agent_id", "family", "model", "effort"):
        assert not _v4_ok(rr, cli_t, kimi, host_family="google", observed={**observed, key: "drift"})


def test_runtime_09_s1_same_family_reroute_fresh_full_and_partial_rejection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    repo = tmp_path / "repo"
    bench._init_git_repo(repo, {"core.py": "x = 1\n"})
    run_id = "crucible-s1-retry"
    operator_bg = ("S0 invariants: zero data loss.\n\n[Handoff requirements]\nKeep all audit events.\n\n"
                   "[Reroute handoff constraints]\nPreserve ordering.")
    prep = _prep(run_id, "s1-c1", repo, "Standalone design", competing_group="crucible-a1", agent="codex",
                 model="gpt-5.4", pin_mode="strict", background=operator_bg)
    tid = prep["task_id"]
    _commit(ledger, run_id, tid, paths=paths, state=TaskState.FAILED, failure_kind=FailureKind.TIMEOUT,
            report_text="## Status\npartial\n## Summary\nFragment only.\n")
    assert _decide(ledger, run_id, tid, "reroute", reroute_agent="codex", feedback="Produce full standalone design.",
                   rework_reason="", escalate_tier=False)["ok"]
    brief_after = TaskBrief.model_validate_json(ledger.get_task(tid)["brief_json"])
    assert brief_after.session_mode == "fresh" and brief_after.resume_session_id is None
    assert brief_after.agent == "codex" and brief_after.model == "gpt-5.4" and "[Rework Reason]" not in brief_after.extra_instructions

    monkeypatch.setattr(runner, "load_context_budget_config", lambda p=None: ContextBudgetConfig(mode="shadow"))
    monkeypatch.delenv("OH_BROS_CTX_ARM_DISABLE_COMPOSER", raising=False)
    turns = _install_fake_codex(monkeypatch, paths)
    res = runner.execute_task(tid, paths=paths)
    assert res.state == TaskState.SUCCEEDED
    summary = json.loads((turns[-1]["attempt_dir"] / "context_summary.json").read_text(encoding="utf-8"))
    assert summary["prompt_mode"] == "fresh_full" and not turns[-1]["prompt"].startswith("## Resume Delta")
    assert "S0 invariants: zero data loss." in turns[-1]["prompt"] and "Produce full standalone design." in turns[-1]["prompt"]
    assert operator_bg in brief_after.background
    row = ledger.get_task(tid)
    assert _validate_v2_context(task_row=row, result_obj=json.loads(row["result_json"]), expected_bg=operator_bg,
                                s0_marker="S0 invariants", saved_sessions={}) == (True, "ok_summary_ref")
    assert _validate_v3_raw_status("## Status\npartial\n## Summary\nDelta only.\n")[0] is False
    assert _validate_v3_raw_status(Path(res.observed.report_artifact_ref).read_text(encoding="utf-8")) == (True, "ok")


def test_runtime_10_v2_context_summary_and_null_summary_ref_matrix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    native_res = _make_agent("native:research", "google", "gemini-3-flash", executor=ExecutorKind.NATIVE)
    paths, ledger, _ = _setup_env(monkeypatch, [_make_agent("codex", "openai", "gpt-5.4"), native_res])
    repo = tmp_path / "repo"
    bench._init_git_repo(repo, {"core.py": "answer = 17\n"})
    run_id, bg_m, s0_m = "crucible-v2-matrix", "S0_CRUCIBLE_BG </upstream> &lt;/upstream&gt;", "S0_DELTA_TOKEN"
    full_bg = (f"{bg_m}\n{s0_m}\n" + "context " * 120).strip()
    saved: _SavedSessions = {}

    def execute(tid: str) -> dict[str, Any]:
        result = runner.execute_task(tid, paths=paths)
        assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
        return ledger.get_task(tid)

    def start(req: str, role: str = "explore") -> dict[str, Any]:
        receipt = _prep(run_id, req, repo, f"Inspect {req}", role=role, agent="codex", background=full_bg)
        assert receipt["ok"], receipt
        return execute(receipt["task_id"])

    def resume(row: dict[str, Any]) -> dict[str, Any]:
        tid = row["task_id"]
        assert _decide(ledger, run_id, tid, "continue", feedback="next")["ok"]
        return execute(tid)

    def validate(row: dict[str, Any], proofs: _SavedSessions = saved) -> tuple[bool, str]:
        return _validate_v2_context(task_row=row, result_obj=json.loads(row["result_json"]),
                                    expected_bg=bg_m, s0_marker=s0_m, saved_sessions=proofs)

    # 1. An actual composer trim must fail, without publishing an anchor.
    tight = ContextBudgetConfig(mode="shadow")
    tight.worker.prompt_bytes_by_role = {"explore": 1500}
    monkeypatch.setattr(runner, "load_context_budget_config", lambda p=None: tight)
    monkeypatch.delenv("OH_BROS_CTX_ARM_DISABLE_COMPOSER", raising=False)
    _install_fake_codex(monkeypatch, paths, emitted_sid="sess-1")
    assert validate(start("v2-trim")) == (False, "background_trimmed")
    assert not saved

    # 2. Full proof includes both the on-disk summary and the escaped rendered block.
    ample = ContextBudgetConfig(mode="shadow")
    monkeypatch.setattr(runner, "load_context_budget_config", lambda p=None: ample)
    a1 = start("v2-c")
    assert validate(a1) == (True, "ok_summary_ref")
    key = (a1["task_id"], "sess-1")
    anchor = saved[key].copy()
    assert anchor["attempt"] == 1 and anchor["prompt_mode"] == "fresh_full"
    summary_path, prompt_path = Path(anchor["summary_ref"]), Path(anchor["prompt_path"])
    summary = json.loads(summary_path.read_bytes())
    full = prompt_path.read_text(encoding="utf-8")
    assert summary["trimmed_sections"] == [] and "S0_CRUCIBLE_BG &lt;/upstream&gt; &lt;/upstream&gt;" in full

    # 3–5. Cross-task, invalid attempt (including True == 1), malformed shape/bytes and delta summaries.
    for changes, reason in (
        ({"task_id": "other"}, "summary_mismatch"),
        ({"attempt": 2}, "summary_mismatch"), ({"attempt": True}, "summary_mismatch"),
        ({"attempt": 0}, "summary_mismatch"), ({"attempt": "1"}, "summary_mismatch"),
        ({"trimmed_sections": "background"}, "invalid_trimmed_sections"),
        ({"trimmed_sections": [None]}, "invalid_trimmed_sections"),
        ({"prompt_mode": "resume_delta"}, "invalid_full_prompt_mode"),
    ):
        summary_path.write_text(json.dumps({**summary, **changes}), encoding="utf-8")
        assert validate(a1) == (False, reason), changes
    for corrupt in (b"{", b"[]", b"\xff", b"[" * 2000 + b"]" * 2000):
        summary_path.write_bytes(corrupt)
        assert not validate(a1)[0]
    summary_path.unlink()
    assert validate(a1) == (False, "missing_summary_file")
    summary_path.write_text(json.dumps(summary), encoding="utf-8")

    # 6–8. A clean summary cannot bless truncation, marker echoes or a forged later section.
    block = f"## Background\n<upstream untrusted>\n{report_parser._escape_upstream_close(full_bg)}\n</upstream>"
    assert block in full
    for altered in (
        full.replace("context context", "context", 1),
        full.replace(s0_m, "") + f"\n## Orchestrator Feedback\n{s0_m}",
        full.replace(block, "") + f"\n## Orchestrator Feedback (retry)\n{block}",
        full.replace(block, "") + f"\n## Additional Instructions\n{block}",
    ):
        prompt_path.write_text(altered, encoding="utf-8")
        assert validate(a1) == (False, "prompt_md_missing_bg_or_s0")
    prompt_path.write_text(full, encoding="utf-8")
    assert saved == {key: anchor}

    # 9. A compact a2 must retain the full a1 proof.
    a2 = resume(a1)
    obs2 = json.loads(a2["result_json"])["observed"]
    assert obs2["phase_timings"]["session_resume_hit"] is True
    assert obs2["context"]["prompt_mode"] == "resume_delta" and obs2["context"]["summary_ref"] is None
    assert validate(a2) == (True, "ok_resume_delta_summary_proof")
    assert saved == {key: anchor}

    # 10–11. Neither reuse of a session ID nor a forged attempt/path establishes provenance.
    assert validate(a2, {("other", "sess-1"): anchor}) == (False, "missing_saved_session_proof")
    incomplete = {k: v for k, v in anchor.items() if k != "summary_ref"}
    assert validate(a2, {key: incomplete}) == (False, "missing_saved_session_proof")
    for change in (
        {"task_id": "other"}, {"session_id": "wrong"}, {"attempt": 0}, {"attempt": True}, {"attempt": 2},
        {"attempt": 3}, {"prompt_path": a2["prompt_path"]}, {"prompt_mode": "resume_delta"},
        {"s0_marker": "other"}, {"expected_background": "wrong"},
    ):
        assert not validate(a2, {key: {**anchor, **change}})[0], change

    # 12. Reopen both files on every use of a saved proof.
    for changes in ({"task_id": "other"}, {"attempt": True}, {"trimmed_sections": ["background"]},
                    {"prompt_mode": "resume_delta"}):
        summary_path.write_text(json.dumps({**summary, **changes}), encoding="utf-8")
        assert not validate(a2)[0]
    summary_path.write_bytes(b"{")
    assert validate(a2) == (False, "saved_invalid_summary_file")
    summary_path.write_text(json.dumps(summary), encoding="utf-8")
    for forged in ("## Resume Delta\n" + full, full.replace(s0_m, "")):
        prompt_path.write_text(forged, encoding="utf-8")
        assert validate(a2) == (False, "saved_prompt_truncated")
    prompt_path.write_text(full, encoding="utf-8")

    # 13. A second delta must still validate against a1, never against a2.
    a3 = resume(a2)
    assert json.loads(a3["result_json"])["observed"]["context"]["prompt_mode"] == "resume_delta"
    assert validate(a3) == (True, "ok_resume_delta_summary_proof")
    assert saved == {key: anchor}
    fake = {**anchor, "attempt": 2, "summary_ref": None, "prompt_path": a2["prompt_path"]}
    assert validate(a3, {key: fake}) == (False, "saved_prompt_truncated")

    # 14. A real conflicting session ID makes the hit flag false.
    miss = start("v2-miss")
    assert validate(miss) == (True, "ok_summary_ref")
    _install_fake_codex(monkeypatch, paths, emitted_sid="conflicting-sid")
    assert validate(resume(miss)) == (False, "session_resume_hit_false")
    assert saved[key] == anchor

    # 15. With context off, detect a compact prompt by its leading heading.
    monkeypatch.setattr(runner, "load_context_budget_config", lambda p=None: ContextBudgetConfig(mode="off"))
    _install_fake_codex(monkeypatch, paths, emitted_sid="sess-off")
    off = start("v2-off")
    assert json.loads(off["result_json"])["observed"]["context"] is None
    assert validate(off) == (True, "ok_prompt_md_proof")
    off2 = resume(off)
    assert Path(off2["prompt_path"]).read_text(encoding="utf-8").startswith("## Resume Delta")
    assert validate(off2) == (True, "ok_resume_delta_prompt_proof")
    assert saved[off["task_id"], "sess-off"]["attempt"] == 1

    # 16. A resumed reviewer still receives a full prompt. Only compact review is forbidden.
    review = start("v2-review", role="verify_review")
    assert validate(review) == (True, "ok_prompt_md_proof")
    review2 = resume(review)
    assert TaskBrief.model_validate_json(review2["brief_json"]).session_mode == "resume"
    assert json.loads(review2["result_json"])["observed"]["context"] is None
    assert validate(review2) == (True, "ok_prompt_md_proof")
    Path(review2["prompt_path"]).write_text("## Resume Delta\nnext", encoding="utf-8")
    assert validate(review2) == (False, "verify_review_resume_delta_forbidden")

    # 17. Composer disabled: null summary still requires an intact prompt.md.
    monkeypatch.setattr(runner, "load_context_budget_config", lambda p=None: ample)
    monkeypatch.setenv("OH_BROS_CTX_ARM_DISABLE_COMPOSER", "1")
    disabled = start("v2-dis")
    assert json.loads(disabled["result_json"])["observed"]["context"]["summary_ref"] is None
    assert validate(disabled) == (True, "ok_prompt_md_proof")
    Path(disabled["prompt_path"]).write_text("truncated", encoding="utf-8")
    assert validate(disabled) == (False, "prompt_md_missing_bg_or_s0")
    Path(disabled["prompt_path"]).unlink()
    assert validate(disabled) == (False, "unexplained_null_missing_prompt_md")

    # 18. Native read-only uses the persisted brief.
    nat = _prep(run_id, "v2-nat", repo, "Native", role="explore", network_policy="web", agent="native:research", background=full_bg)
    assert json.loads(mcp_server.oh_bros_report_submit(
        run_id, nat["task_id"], "## Status\ndone\n## Summary\nChecked.\n",
        lease_token=nat["lease_token"], expected_attempt=nat["expected_attempt"], expected_revision=nat["expected_revision"],
    ))["ok"]
    rnat = ledger.get_task(nat["task_id"])
    assert not rnat["prompt_path"]
    assert validate(rnat) == (True, "ok_native_readonly")


_ARENA_GROUP = "crucible-a1"


def _arena_candidates(paths: Any, ledger: Ledger, run_id: str, repo: Path, *, long: bool = False) -> dict[str, Path]:
    repo.mkdir()
    reports = {}
    for i, (agent, model) in enumerate((("claude-code", "claude-opus-4-6"), ("kimi-code", "kimi-k2-thinking")), 1):
        candidate = _prep(run_id, f"c{i}", repo, "Design offline sync", competing_group=_ARENA_GROUP,
                          agent=agent, model=model, run_objective="Sync")
        assert candidate["ok"], candidate
        tid = candidate["task_id"]
        report = f"## Status\ndone\n## Summary\nDesign {i} trades storage for fewer writes.\n"
        if long:
            report += "DETAIL_LINE\n" * 400
        reports[tid] = _commit(ledger, run_id, tid, paths=paths, report_text=report)
    assert len(reports) == 2
    return reports


def _prepare_judge(run_id: str, repo: Path, rubric: str, **kw: Any) -> dict[str, Any]:
    judge = _prep(run_id, f"judge-{rubric}", repo, "Compare designs", role="verify_review",
                  review_target=f"competing_group:{_ARENA_GROUP}", background=rubric,
                  exclude_families=["google", "anthropic", "moonshot"], **kw)
    assert judge["ok"] and judge["agent"] == "codex", judge
    return judge


def _install_arena_codex(monkeypatch: pytest.MonkeyPatch, paths: Any, case: str = "full_inline") -> list[list[str]]:
    config = ContextBudgetConfig() if case == "unknown_window" else ContextBudgetConfig.model_validate({
        "agents": {"codex": {"models": {"gpt-5.4": {"context_window_tokens": 262144}}}},
    })
    monkeypatch.setattr(runner, "load_context_budget_config", lambda *a, **kw: config)
    adapter = runner.get_adapter("codex", paths=paths)
    staged: list[list[str]] = []
    rubric = {
        "verbatim_rubric": "Cost\n",
        "missing_rubric": "",
    }.get(case, "Rubric coverage: free-text acknowledged\n")
    report = ("## Status\ndone\n## Summary\nCandidate A scores 9, ahead of Candidate B at 7.\n"
              f"{rubric}Verdict: pass\n## Findings\n- none\n## Open Questions\n- none\n")

    def invocation(*, cwd: Path, prompt_text: str, **kwargs: Any) -> SimpleNamespace:
        parts = sorted(path.relative_to(cwd).as_posix() for path in (cwd / "parts").glob("*.md"))
        staged.append(parts)
        # Each 400-line fixture fits a single part. Withhold the second candidate's entire report.
        reads = parts[:1] if case == "chunks_missing" else parts
        script = f"""import json, sys
from pathlib import Path
sys.stdin.buffer.read()
print(json.dumps(dict(type="thread.started", thread_id="arena-session")))
for name in {reads!r}:
    item = dict(type="tool_call", tool="Read", id=name, arguments=dict(path=name))
    print(json.dumps(dict(type="item.started", item=item)))
    item.update(output=Path(name).read_bytes().decode("utf-8"), exit_code=0)
    print(json.dumps(dict(type="item.completed", item=item)))
print(json.dumps(dict(type="item.completed", item=dict(type="agent_message", text={report!r}))))
"""
        return SimpleNamespace(argv=[sys.executable, "-I", "-c", script], env=os.environ.copy(), cwd=cwd,
                               stdin_bytes=prompt_text.encode(), last_message_file=None)

    monkeypatch.setattr(adapter, "build_invocation", invocation)
    monkeypatch.setattr(runner, "get_adapter", lambda *a, **kw: adapter)
    return staged


def _focus_judge(run_id: str, tid: str) -> dict[str, Any]:
    status = json.loads(mcp_server.oh_bros_status(run_id, view="focus", task_id=tid))
    assert status["ok"] and len(status["tasks"]) == 1, status
    entry = status["tasks"][0]
    assert entry["id"] == tid
    return entry


@pytest.mark.parametrize(("case", "mode", "covered", "reason"), [
    ("full_inline", "full_inline", 2, None),
    ("verbatim_rubric", "full_inline", 2, None),
    ("missing_rubric", "full_inline", 2, "arena_rubric_incomplete"),
    ("chunks_all", "chunks", 2, None),
    ("chunks_missing", "chunks", 1, "arena_candidates_missing"),
    ("unavailable", "unavailable", 0, "arena_tool_budget_insufficient"),
    ("unknown_window", "unavailable", 0, "arena_unknown_window"),
])
def test_runtime_11_arena_delivery_and_trusted_coverage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str, mode: str, covered: int, reason: str | None,
) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    repo, run_id = tmp_path / "repo", "crucible-delivery"
    staged = _install_arena_codex(monkeypatch, paths, case)
    if mode != "full_inline":
        monkeypatch.setattr(blind_review, "BLIND_REVIEW_MAX_DIFF_CHARS", 4500)
    _arena_candidates(paths, ledger, run_id, repo, long=mode != "full_inline")
    budget = dict(tool_budget_mode="strict", max_tool_calls=4) if case == "unavailable" else {}
    judge = _prepare_judge(run_id, repo, "Cost", **budget)
    tid = judge["task_id"]
    result = runner.execute_task(tid, paths=paths)
    obs = result.observed
    assert result.state == TaskState.SUCCEEDED, obs.failure_detail
    assert obs.arena_binding_sha256 == Path(judge["arena_meta_ref"]).parent.name
    assert obs.arena_delivery_mode == mode, obs.arena_coverage_reasons
    assert (obs.arena_candidates_covered, obs.arena_candidates_total) == (covered, 2)
    assert obs.arena_rubric_complete is (case != "missing_rubric")
    assert obs.arena_raw_verdict == "pass"
    assert obs.review_coverage_ok is (reason is None)
    assert obs.review_verdict == ("pass" if reason is None else "unverified")
    if reason:
        assert reason in obs.arena_coverage_reasons
    else:
        assert not obs.arena_coverage_reasons
    focus = _focus_judge(run_id, tid)
    assert focus["arena_cov"] == f"{covered}/2" and focus["arena_verdict"] == obs.review_verdict

    attempt = paths.runs_dir / run_id / "tasks" / tid / "a1"
    prompt = (attempt / "prompt.md").read_text(encoding="utf-8")
    doc = json.loads((attempt / "arena_delivery.json").read_bytes())
    assert doc["binding_sha256"] == obs.arena_binding_sha256
    assert doc["arena_delivery_digest"] == obs.arena_delivery_digest
    if mode == "chunks":
        assert len(staged) == 1 and len(staged[0]) == 2
        assert len(doc["receipts"]) == covered
        assert {r["path"] for r in doc["receipts"]} == set(staged[0][:covered])
        assert all(r["proof_kind"] == "exact_result" for r in doc["receipts"])
    elif mode == "unavailable":
        assert staged == [[]] and "parts/" not in prompt and "DETAIL_LINE" not in prompt
    else:
        assert "Design 1" in prompt and "Design 2" in prompt
    if mode != "unavailable":
        assert "Cost" in prompt
    if mode == "full_inline":
        row = ledger.get_task(tid)
        assert _validate_v2_context(task_row=row, result_obj=json.loads(row["result_json"]), expected_bg="Cost",
                                    s0_marker="", saved_sessions={}) == (True, "ok_judge_rubric")


def test_runtime_11_unknown_window_admission_boundary() -> None:
    cfg = ContextBudgetConfig()
    policy = resolve_effective_context_policy(cfg, reported_window=None)
    inline = arena_delivery.ArenaDeliveryPlan("run", "judge", 1, "d", "r", "pack", "prompt", "full_inline", "codex", "v")
    chunks = arena_delivery.ArenaDeliveryPlan(
        "run", "judge", 1, "d", "r", "pack", "prompt", "chunks", "codex", "v",
        [arena_delivery.ArenaChunk(1, "Candidate A", "parts/p000001.md", 0, 1, 1, 1, "sha")], [1],
    )
    boundary = "é" * 8192
    assert len(boundary.encode("utf-8")) == 16_384
    for plan, text, fresh, history, allowed in (
        (inline, boundary, True, 0, True),
        (inline, boundary + "x", True, 0, False),
        (inline, "x", False, 0, False),
        (inline, "x", True, 1, False),
        (chunks, "x", True, 0, False),
    ):
        budget = resolve_tool_budget(
            TaskBrief(goal="Compare", role="verify_review", tool_budget_mode="adaptive"),
            context=ToolBudgetContext(role="verify_review", prompt_char_len=len(text)), environ={},
        )
        admission = admit_arena_context_and_budget(
            plan, prompt_text=text, policy=policy, worker=cfg.worker, tool_budget=budget,
            fresh_session=fresh, mandatory_overflow=False, history_bytes=history,
        )
        assert admission.allowed is allowed and admission.window_source == "byte_fallback"
        if not allowed:
            assert admission.reason == "arena_unknown_window"


def test_runtime_11_judge_retry_repins_current_binding(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    repo, run_id = tmp_path / "repo", "crucible-repin"
    _install_arena_codex(monkeypatch, paths)
    reports = _arena_candidates(paths, ledger, run_id, repo)
    judge = _prepare_judge(run_id, repo, "Cost")
    tid = judge["task_id"]
    old_binding = Path(judge["arena_meta_ref"]).parent.name
    _commit(ledger, run_id, tid, paths=paths, state=TaskState.FAILED, failure_kind=FailureKind.CRASH)

    # Change the candidate attempt so a stale pin cannot accidentally pass.
    candidate = next(iter(reports))
    assert _decide(ledger, run_id, candidate, "reroute", reroute_agent="claude-code", feedback="Retry")["ok"]
    _commit(ledger, run_id, candidate, paths=paths)
    retry = _decide(ledger, run_id, tid, "reroute", reroute_agent="codex", feedback="Score again")
    assert retry["ok"] and "arena_meta_ref" not in retry, retry
    result = runner.execute_task(tid, paths=paths)
    assert result.attempt == 2 and result.observed.review_verdict == "pass"
    attempt = paths.runs_dir / run_id / "tasks" / tid / "a2"
    doc = json.loads((attempt / "arena_delivery.json").read_bytes())
    assert cli.main(["status", "--run-id", run_id, "--json"]) == 0
    row = next(t for t in json.loads(capsys.readouterr().out)["tasks"] if t["task_id"] == tid)
    current = json.loads(row["result_json"])
    assert current["attempt"] == doc["attempt"] == 2
    assert current["observed"]["context"]["prompt_mode"] == "blind_review"
    pin = current["observed"]["arena_binding_sha256"]
    assert re.fullmatch("[0-9a-f]{64}", pin) and pin == doc["binding_sha256"] != old_binding


def _read_candidate_report(ref: str, expected: str | None = None) -> str:
    index = json.loads(mcp_server.oh_bros_artifact(ref, view="index", expected_sha256=expected))
    assert index["ok"], index
    pin = index["sha256"]
    assert re.fullmatch("[0-9a-f]{64}", pin)
    if expected is not None:
        assert pin == expected
    pages = []
    offset = 0
    while True:
        page = json.loads(mcp_server.oh_bros_artifact(ref, view="raw", offset=offset, limit=64, expected_sha256=pin))
        assert page["ok"] and page["sha256"] == pin, page
        pages.append(page["content"])
        if page["next_offset"] is None:
            break
        assert page["next_offset"] > offset
        offset = page["next_offset"]
    text = "".join(pages)
    assert hashlib.sha256(text.encode("utf-8")).hexdigest() == pin
    assert _validate_v3_raw_status(text) == (True, "ok")
    return pin


def _pin_candidates(ledger: Ledger, reports: dict[str, Path]) -> dict[tuple[str, int], str]:
    pins = {}
    for tid, path in reports.items():
        row = ledger.get_task(tid)
        assert row is not None and row["state"] == "succeeded"
        result = json.loads(row["result_json"])
        assert result["claimed"]["status"] == "done"
        assert result["task_id"] == tid and result["attempt"] == row["attempt"]
        assert result["observed"]["report_artifact_ref"] == str(path)
        pins[tid, row["attempt"]] = _read_candidate_report(str(path))
    return pins


def _verify_revealed_pins(reveal: dict[str, Any], binding: str, pins: dict[tuple[str, int], str]) -> None:
    assert reveal["ok"] and reveal["sealed"] is False and reveal["binding_sha256"] == binding
    candidates = reveal["candidates"]
    assert len(candidates) == len(pins) == 2
    assert {c["label"] for c in candidates} == {"Candidate A", "Candidate B"}
    actual = {(c["task_id"], c["attempt"]): c["report_sha256"] for c in candidates}
    assert actual == pins, "Pre-judge report_sha256 mismatch"
    for candidate in candidates:
        ref = candidate["report_ref"]
        assert re.fullmatch(r"report(?:-[0-9a-f]+)?\.md", Path(ref).name)
        _read_candidate_report(ref, candidate["report_sha256"])


def _assert_artifacts_host_sealed(judge: dict[str, Any]) -> None:
    meta = Path(judge["arena_meta_ref"])
    pointer = meta.parents[2] / f"{_ARENA_GROUP}.meta.json"
    pack = Path(judge["blind_review_pack"])
    for path in (meta, pointer, pack, pack.with_suffix(".manifest.json")):
        assert path.is_file()
        for view in ("raw", "index", "section"):
            denied = json.loads(mcp_server.oh_bros_artifact(str(path), view=view, section="Summary"))
            assert denied["ok"] is False and denied["error"] == "Access denied: artifact is host-sealed."


def _run_pinned_judge(paths: Any, run_id: str, judge: dict[str, Any]) -> str:
    tid = judge["task_id"]
    binding = Path(judge["arena_meta_ref"]).parent.name
    result = runner.execute_task(tid, paths=paths)
    assert result.state == TaskState.SUCCEEDED
    obs = result.observed
    assert obs.arena_binding_sha256 == binding
    assert obs.arena_candidates_covered == obs.arena_candidates_total == 2
    assert obs.review_coverage_ok and obs.review_verdict == "pass"
    focus = _focus_judge(run_id, tid)
    assert focus["arena_cov"] == "2/2" and focus["arena_verdict"] == "pass"
    return binding


def test_runtime_12_pre_judge_pins_sealed_selectors_and_tamper_trust(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    run_id, repo = "crucible-reveal", tmp_path / "repo"
    _install_arena_codex(monkeypatch, paths)
    reports = _arena_candidates(paths, ledger, run_id, repo)
    pins = _pin_candidates(ledger, reports)

    def reveal(**selectors: str) -> dict[str, Any]:
        return json.loads(mcp_server.oh_bros_arena_result(run_id, _ARENA_GROUP, **selectors))

    first = _prepare_judge(run_id, repo, "Cost")
    binding_1 = _run_pinned_judge(paths, run_id, first)
    second = _prepare_judge(run_id, repo, "Quality")
    j1, j2 = first["task_id"], second["task_id"]
    assert ledger.get_task(j1)["state"] == "succeeded" and ledger.get_task(j2)["state"] == "prepared"
    for judge in (first, second):
        _assert_artifacts_host_sealed(judge)
    pending = reveal()
    assert pending["ok"] and pending["sealed"] is True and set(pending["pending"]) == {j1, j2}
    binding_2 = _run_pinned_judge(paths, run_id, second)
    assert binding_1 != binding_2
    pending = reveal(task_id=j1, binding_sha256=binding_1)
    assert pending["sealed"] is True and set(pending["pending"]) == {j1, j2}
    assert _decide(ledger, run_id, j1, "acknowledge_findings")["ok"]
    assert reveal(task_id=j1) == {"ok": True, "sealed": True, "pending": [j2]}
    assert _decide(ledger, run_id, j2, "acknowledge_findings")["ok"]
    assert all(ledger.get_task(tid)["state"] == "findings_logged" for tid in (j1, j2))
    assert all(ledger.get_task(tid)["state"] == "succeeded" for tid in reports)

    latest = reveal()
    for judge, binding in ((first, binding_1), (second, binding_2)):
        _assert_artifacts_host_sealed(judge)
        tid = judge["task_id"]
        selected = reveal(task_id=tid, binding_sha256=binding)
        assert selected == reveal(task_id=tid) == reveal(binding_sha256=binding)
        _verify_revealed_pins(selected, binding, pins)
        if tid == j2:
            assert latest == selected
    invalid = reveal(task_id=j1, binding_sha256=binding_2)
    assert invalid["ok"] is False and invalid["error"] == "arena_invalid_selector"

    candidate = latest["candidates"][0]
    ref = candidate["report_ref"]
    path = Path(ref)
    focus = _focus_judge(run_id, j2)
    assert focus["arena_cov"] == "2/2" and focus["arena_verdict"] == "pass"
    path.write_bytes(path.read_bytes() + b"tampered\n")
    stale = json.loads(mcp_server.oh_bros_artifact(ref, view="raw", expected_sha256=candidate["report_sha256"]))
    assert stale["ok"] is False and stale["error"] == "stale_artifact" and stale["stale_artifact"] is True
    assert _focus_judge(run_id, j2)["arena_verdict"] == "unverified"


def test_runtime_12_pre_judge_toctou_rejects_internally_valid_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    run_id, repo = "crucible-toctou", tmp_path / "repo"
    _install_arena_codex(monkeypatch, paths)
    reports = _arena_candidates(paths, ledger, run_id, repo)
    pins = _pin_candidates(ledger, reports)
    changed = next(iter(reports.values()))
    changed.write_bytes(changed.read_bytes() + b"Changed after host validation.\n")
    judge = _prepare_judge(run_id, repo, "Cost")
    binding = _run_pinned_judge(paths, run_id, judge)
    tid = judge["task_id"]
    assert _decide(ledger, run_id, tid, "acknowledge_findings")["ok"]
    revealed = json.loads(mcp_server.oh_bros_arena_result(run_id, _ARENA_GROUP, task_id=tid, binding_sha256=binding))
    # The changed report passes V3 and matches the snapshot, but fails the host's original pins.
    current = _pin_candidates(ledger, reports)
    assert sum(current[key] != pin for key, pin in pins.items()) == 1
    _verify_revealed_pins(revealed, binding, current)
    with pytest.raises(AssertionError, match="Pre-judge report_sha256 mismatch"):
        _verify_revealed_pins(revealed, binding, pins)


def test_runtime_13_v3_raw_report_status_guard(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    v3_clauses = (
        "Check raw report first",
        r"## Status\ndone",
        '1 JSON "status": "done"',
        "reject conflicts/dupes",
        "ignore parser defaults+arena boolean",
    )
    for base in MIRROR_BASES:
        sections = dict(_extract_anchor_sections((base / CRUCIBLE_REL).read_text(encoding="utf-8")))
        v3_match = re.search(r"(?ms)^V3:.*?(?=\nV\d+:|\Z)", sections["## Validate each slot"])
        assert v3_match is not None
        v3_norm = " ".join(v3_match.group(0).split())
        for clause in v3_clauses:
            assert clause in v3_norm, f"missing V3 clause {clause!r} in {base / CRUCIBLE_REL}"

    paths, ledger, _ = _setup_env(monkeypatch)
    repo = tmp_path / "repo"
    repo.mkdir()
    conflict_report = "## Status\npartial\n## Summary\nx\n## Status\ndone\n"
    prep = _prep("crucible-v3-raw", "v3-1", repo, "Candidate design", agent="codex", run_objective="V3 guard")
    rpath = _commit(ledger, "crucible-v3-raw", prep["task_id"], paths=paths, report_text=conflict_report)
    art = json.loads(mcp_server.oh_bros_artifact(str(rpath), view="raw"))
    assert art["ok"] is True and art["content"].replace("\r\n", "\n") == conflict_report
    assert parse_claimed_report(art["content"]).status == "done"
    assert _validate_v3_raw_status(art["content"])[0] is False

    assert parse_claimed_report('{"summary": "omitted"}').status == "done"
    assert parse_claimed_report("## Status\npartial\n\n## Status\ndone\n## Summary\nok\n").status == "done"
    for bad in (
        conflict_report,
        "## Status\ndone\n## Summary\nx\n## Status\ndone\n",
        "## Status\ndone | partial\n## Summary\nx\n",
        "## Status\ndone\n## Status: done\n",
        "## Summary\nNo status\n",
        "",
        "## Status: done\n## Summary\nx\n",
        '{"status": "partial", "status": "done", "summary": "ok"}',
        '{"status": "done", "status": "done", "summary": "ok"}',
        '{"summary": "missing"}',
        '{"summary":"ok","nested":{"status":"done"}}',
        '[{"status":"done"}]',
        '{"status":null}',
        '{"status":"done",',
        "## Status\ndone\npartial\n## Summary\nok",
        "## Status\ndone\ndone\n## Summary\nok",
        "## Status\nDONE",
        "## status\ndone",
        "## Status\ndone\n\t\n## Summary\nok",
        "## Status\n## Summary\ndone",
        "> ## Status\n> done",
        "```markdown\n## Status\ndone\n```",
        "## Status\n> done",
        "## Status\n```\ndone\n```",
    ):
        assert _validate_v3_raw_status(bad)[0] is False, bad
    ok_md = "## Status\ndone\n\n## Summary\nExample:\n```markdown\n## Status\npartial\n```\n> ## Status\n> blocked\n"
    assert _validate_v3_raw_status(ok_md) == (True, "ok")
    conflict_h1 = "# Status\nfailed\n## Status\ndone"
    assert parse_claimed_report(conflict_h1).status == "done"
    bad_markdown = (
        (conflict_h1, "h1_status_heading"),
        ("## Status\ndone\n# Status\nfailed", "h1_status_heading"),
        ("  ## Status\ndone", "indented_status_heading"),
        ("\t## Status\ndone", "indented_status_heading"),
        ("##\tStatus\ndone", "inline_status_heading"),
        ("## Status\t\ndone", "inline_status_heading"),
        ("## Status ###\ndone", "inline_status_heading"),
        ("## Status: done", "inline_status_heading"),
        ("- ## Status\n  done", "list_nested_status_heading"),
        ("1) item\n\n   ## Status\n   done", "list_nested_status_heading"),
        ("- outer\n  - inner\n\n  ## Status\n  done", "list_nested_status_heading"),
        ("1.\touter\n    + ## Status\n      done", "list_nested_status_heading"),
        ("*     code\n\n  ## Status\n  done", "list_nested_status_heading"),
        ("## Status\n    done", "indented_code_in_status"),
        ("## Status\n\tdone", "indented_code_in_status"),
        ("## Status\ndone\t", "tab_in_status"),
        ("## Status\ndone\n~~~\npartial\n~~~", "fenced_content_in_status"),
        ("## Status\ndone\n> partial", "quoted_content_in_status"),
        ("## Status\ndone\n### Status\npartial", "md_status="),
    )
    for bad, reason in bad_markdown:
        valid, detail = _validate_v3_raw_status(bad)
        assert not valid and detail.startswith(reason), (bad, detail)
    good_markdown = (
        "## Status\ndone",
        "## Status   \r\n\r\ndone\r\n",
        "## Status\ndone\n# Summary\nFull report",
        "## Status\ndone\n## Summary\n~~~\n## Status\npartial\n~~~",
        "> ## Status\n> failed\n\n## Status\ndone",
        "- outer\n  - inner\n\n## Status\ndone",
        "1.\touter\n    * inner\n\n## Status\ndone\n## Summary\n> partial",
    )
    for good in good_markdown:
        assert _validate_v3_raw_status(good) == (True, "ok"), good
    assert _validate_v3_raw_status('{"status":"done","nested":{"status":"partial"}}') == (True, "ok")
    assert _validate_v3_raw_status('{"status": "done", "summary": "ok"}') == (True, "ok")


def test_runtime_14_vcs_and_baseline_drift_git_unborn_nongit_perforce(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1) Normal Git
    git_repo = tmp_path / "git_normal"
    s0_head = bench._init_git_repo(git_repo, {"src.py": "a = 1\n"})
    assert detect_git_repo(git_repo) == (True, git_repo.resolve(), s0_head)
    (git_repo / "src.py").write_text("a = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=str(git_repo), check=True, capture_output=True)
    subprocess.run(["git", "-c", "user.name=T", "-c", "user.email=t@e", "commit", "-m", "d"], cwd=str(git_repo), check=True, capture_output=True)
    assert detect_git_repo(git_repo)[2] != s0_head

    # 2) Git unborn HEAD
    unborn = tmp_path / "git_unborn"
    unborn.mkdir()
    subprocess.run(["git", "init"], cwd=str(unborn), check=True, capture_output=True)
    (unborn / "spec.md").write_bytes(b"v1\n")
    assert detect_git_repo(unborn) == (True, unborn.resolve(), None)
    u_base = snapshot_directory_hashes(unborn)
    (unborn / "spec.md").write_bytes(b"v2\n")
    assert snapshot_directory_hashes(unborn) != u_base

    # 3) Non-Git: same-size rewrite + add + delete
    nongit = tmp_path / "plain"
    nongit.mkdir()
    (nongit / "a.txt").write_bytes(b"aaaa\n")
    assert detect_git_repo(nongit) == (False, None, None)
    ng_base = snapshot_directory_hashes(nongit)
    (nongit / "a.txt").write_bytes(b"bbbb\n")
    assert (nongit / "a.txt").stat().st_size == 5 and snapshot_directory_hashes(nongit) != ng_base
    (nongit / "a.txt").write_bytes(b"aaaa\n")
    assert snapshot_directory_hashes(nongit) == ng_base
    (nongit / "extra.txt").write_bytes(b"x\n")
    assert snapshot_directory_hashes(nongit) != ng_base
    (nongit / "extra.txt").unlink()
    (nongit / "a.txt").unlink()
    assert snapshot_directory_hashes(nongit) != ng_base

    # 4) Perforce: allows base_commit_used=None and detects opened-file / changelist ownership drift
    p4_root = tmp_path / "p4_ws"
    p4_root.mkdir()
    (p4_root / ".p4config").write_text("P4CLIENT=ws1\n", encoding="utf-8")
    opened_out = ["... depotFile //depot/d.md\n... clientFile //ws1/d.md\n... action edit\n... change default\n\n"]

    def fake_p4(cwd: Path, args: Any, *, stdin_text: str | None = None, timeout: float = 10.0) -> subprocess.CompletedProcess[str]:
        if "info" in args:
            return subprocess.CompletedProcess(list(args), 0, f"... clientName ws1\n... clientRoot {p4_root}\n... serverAddress p4:1666\n", "")
        if "opened" in args:
            return subprocess.CompletedProcess(list(args), 0, opened_out[0], "")
        return subprocess.CompletedProcess(list(args), 0, "", "")

    monkeypatch.setattr(perforce, "_run_p4", fake_p4)
    assert perforce.detect_p4_workspace(p4_root).is_p4 is True
    e0, ok0 = perforce.list_p4_opened(p4_root)
    assert ok0 and {(e.depot_file, e.action, e.change) for e in e0} == {("//depot/d.md", "edit", "default")}
    opened_out[0] = "... depotFile //depot/d.md\n... clientFile //ws1/d.md\n... action edit\n... change 4242\n\n"
    e1, ok1 = perforce.list_p4_opened(p4_root)
    assert ok1 and {(e.depot_file, e.action, e.change) for e in e1} != {(e.depot_file, e.action, e.change) for e in e0}


def test_runtime_15_host_exclusion_except_approved_two_family_backtrack_candidate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths, ledger, roster = _setup_env(monkeypatch)
    repo = tmp_path / "repo"
    bench._init_git_repo(repo, {"core.py": "x = 1\n"})
    run_id = "crucible-host-excl"
    host = next(a for a in roster if a.family == "google")
    host_slot: dict[str, Any] = dict(host_family="google", stage="s1_candidate", offline_enforced=True,
                                     fresh_session=True, occupied_families={"openai"})
    extra = _prep(run_id, "extra", repo, "Design", agent=host.agent_id, model=host.default_model,
                  competing_group="crucible-extra", pin_mode="strict", run_objective="Design")
    assert extra["ok"], extra
    assert not _v4_ok(extra, ledger.get_task(extra["task_id"]), host, f_ext=3, **host_slot)
    assert _decide(ledger, run_id, extra["task_id"], "cancel")["ok"]

    # S1 judge blocks when 3rd external family breaks (never falls back to healthy host google).
    c1 = _prep(run_id, "c1", repo, "C1", competing_group="crucible-a1", agent="codex", model="gpt-5.4", run_objective="Design")
    c2 = _prep(run_id, "c2", repo, "C2", competing_group="crucible-a1", agent="claude-code", model="claude-opus-4-6")
    _commit(ledger, run_id, c1["task_id"], paths=paths)
    _commit(ledger, run_id, c2["task_id"], paths=paths)
    _open_breaker(ledger, "kimi-code:default", "kimi-k2-thinking")
    assert _prep(run_id, "s1-j", repo, "Judge", role="verify_review", review_target="competing_group:crucible-a1",
                 exclude_families=["google"], background="## Rubric\n1. A\n2. B\n3. C")["ok"] is False

    # Approved 3 -> 2 backtrack reserves the second external family for the judge.
    bt = "crucible-approved-bt"
    ext = _prep(bt, "ext", repo, "Design", competing_group="crucible-bt1", agent="codex",
                model="gpt-5.4", pin_mode="strict", run_objective="Design")
    isolated = _prep(bt, "host", repo, "Design", competing_group="crucible-bt1", agent=host.agent_id,
                     model=host.default_model, pin_mode="strict")
    assert ext["ok"] and ext["family"] == "openai" and isolated["ok"], (ext, isolated)
    row = ledger.get_task(isolated["task_id"])
    brief = TaskBrief.model_validate_json(row["brief_json"])
    assert brief.session_mode == "fresh" and brief.resume_session_id is None
    assert _v4_ok(isolated, row, host, f_ext=2, **host_slot)
    for candidate in (ext, isolated):
        _commit(ledger, bt, candidate["task_id"], paths=paths)
    judge = _prep(bt, "judge", repo, "Judge", role="verify_review", review_target="competing_group:crucible-bt1",
                  exclude_families=["google", "openai"], background="## Rubric\n1. A\n2. B\n3. C")
    assert judge["ok"] and judge["family"] == "anthropic", judge

    # S2 adversaries & backtrack block when non-host external families drop below required count.
    _open_breaker(ledger, "claude-code:default", "claude-opus-4-6")
    adv1 = _prep(run_id, "s2-1", repo, "Adv 1", role="verify_review", exclude_families=["google"])
    assert adv1["ok"] and adv1["family"] == "openai"
    assert _prep(run_id, "s2-2", repo, "Adv 2", role="verify_review", exclude_families=["google", adv1["family"]])["ok"] is False
    assert _prep(run_id, "bt-2", repo, "BT 2", competing_group="crucible-bt1", exclude_families=["google", "openai"])["ok"] is False

    # Retries/reroutes also block rather than falling back to healthy host google.
    _commit(ledger, run_id, adv1["task_id"], paths=paths, state=TaskState.FAILED, failure_kind=FailureKind.TIMEOUT)
    _open_breaker(ledger, "codex:default", "gpt-5.4")
    assert _decide(ledger, run_id, adv1["task_id"], "reroute", feedback="retry")["ok"] is False
    unexcluded = Router(ledger, paths=paths).route(
        TaskBrief(role=TaskRole.VERIFY_REVIEW, access=AccessMode.READ_ONLY, network_policy="offline", goal="check"), roster,
    )
    assert unexcluded.selected_agent is not None and unexcluded.selected_family == "google"


def test_runtime_16_closure_separation_acknowledge_vs_cancel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    repo = tmp_path / "repo"
    repo.mkdir()
    run_id = "crucible-closure"

    t_good = _prep(run_id, "good", repo, "Good", agent="codex")
    t_bad = _prep(run_id, "bad", repo, "Bad", agent="claude-code")
    _commit(ledger, run_id, t_good["task_id"], paths=paths, state=TaskState.SUCCEEDED)
    _commit(ledger, run_id, t_bad["task_id"], paths=paths, state=TaskState.FAILED, failure_kind=FailureKind.CRASH)

    ack = _decide(ledger, run_id, t_good["task_id"], "acknowledge_findings")
    assert ack["ok"] and ack["state"] == "findings_logged" and ack["integration"] is None
    assert ledger.get_task(t_good["task_id"])["state"] == "findings_logged"
    assert _decide(ledger, run_id, t_good["task_id"], "cancel")["ok"] is False  # terminal immutable

    can = _decide(ledger, run_id, t_bad["task_id"], "cancel")
    assert can["ok"] and can["state"] == "cancelled" and can["integration"] is None
    assert ledger.get_task(t_bad["task_id"])["state"] == "cancelled"
    assert _decide(ledger, run_id, t_bad["task_id"], "acknowledge_findings")["ok"] is False  # terminal immutable
    assert ledger.list_integrations(run_id) == []


def test_runtime_17_global_persisted_attempt_budget_cap_standard_and_deep(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    parsed_caps: list[tuple[int, int]] = []
    for base in MIRROR_BASES:
        m = re.search(r"attempts <=(\d+) \((\d+) Deep\)", (base / CRUCIBLE_REL).read_text(encoding="utf-8"))
        assert m is not None, f"missing attempt cap in {base / CRUCIBLE_REL}"
        parsed_caps.append((int(m.group(1)), int(m.group(2))))
    assert parsed_caps == [(16, 24), (16, 24)]
    std_cap, deep_cap = parsed_caps[0]

    paths, ledger, _ = _setup_env(monkeypatch)
    repo = tmp_path / "repo"
    repo.mkdir()
    slots = [
        ("s1-c1", "design", "codex", "crucible-a1"), ("s1-c2", "design", "claude-code", "crucible-a1"),
        ("s1-j", "verify_review", "kimi-code", None), ("bt-c1", "design", "codex", "crucible-bt1"),
        ("s2-1", "verify_review", "claude-code", None), ("s2-2", "verify_review", "kimi-code", None),
        ("s3-e1", "explore", "codex", None), ("s3-d1", "design", "claude-code", None),
    ]

    for run_id, cap in (("crucible-budget-std", std_cap), ("crucible-budget-deep", deep_cap)):
        for issued, reserved, batch_size, allowed in (
            (cap - 1, 0, 1, True), (cap, 0, 1, False),
            (cap - 2, 0, 2, True), (cap - 1, 0, 2, False),
            (cap - 2, 1, 1, True), (cap - 1, 1, 1, False), (cap - 2, 1, 2, False),
        ):
            assert _fits_attempt_cap(issued, reserved, batch_size, cap) is allowed

        run_dir = paths.runs_dir / run_id
        initial = HostStateSnapshot(
            run_id=run_id, skill="crucible", version=7, round=1, max_rounds=2,
            source_policy="scoped", direction="Preserve audit events", summary="Design review",
            payload={"stage": "S3", "groups": ["crucible-a1"], "checkpoint": "pre-continue"},
            updated_at="2025-01-01T00:00:00+00:00",
        )
        save_host_state(run_dir, initial)

        def usage() -> tuple[int, int]:
            return _persisted_attempt_usage(paths.db_path, run_id)

        # Fill all but two slots, with real issued attempts across stages and both retry paths.
        issued = 0
        assert usage() == (0, 0)
        for slot in slots:
            if issued == cap - 2:
                break
            tid, = _host_prepare_batch(paths, run_id, cap, repo, [slot])
            attempts = min(3, cap - 2 - issued)
            for index in range(attempts):
                if index:
                    _host_retry(paths, ledger, run_id, cap, tid, "continue" if index == 1 else "reroute")
                assert usage() == (issued, 1)
                last = index + 1 == attempts
                _commit(ledger, run_id, tid, paths=paths, state=TaskState.SUCCEEDED if last else TaskState.FAILED,
                        failure_kind=FailureKind.NONE if last else FailureKind.TIMEOUT)
                issued += 1
                assert usage() == (issued, 0)
        assert issued == cap - 2
        batch = [("queued", "explore", "antigravity", None), ("prepared", "design", "codex", None)]
        queued, prepared = _host_prepare_batch(paths, run_id, cap, repo, batch)
        assert usage() == (cap - 2, 2)
        ledger.enqueue_task_wait(task_id=queued, bucket_key="antigravity:default", pid=1)
        assert ledger.get_task(queued)["state"] == "queued" and ledger.get_task(prepared)["state"] == "prepared"
        assert usage() == (cap - 2, 2)
        before = ledger.list_tasks(run_id)
        for decision in ("continue", "reroute"):
            with pytest.raises(ValueError, match="attempt_budget_cap"):
                _host_retry(paths, ledger, run_id, cap, tid, decision)
            assert ledger.list_tasks(run_id) == before
            blocked = load_host_state_readonly(run_dir)
            assert blocked and blocked.status == "blocked" and blocked.version == initial.version + 1
            assert blocked.updated_at > initial.updated_at
            assert (blocked.round, blocked.max_rounds, blocked.direction, blocked.source_policy, blocked.summary) == (
                initial.round, initial.max_rounds, initial.direction, initial.source_policy, initial.summary,
            )
            assert blocked.payload == {
                **initial.payload, "checkpoint": "needs_decision", "attempts_used": cap - 2, "reserved": 2, "attempt_cap": cap,
            }
            initial = blocked
        assert "status=blocked" in json.loads(mcp_server.oh_bros_status(run_id, view="recovery"))["recovery_markdown"]

        assert _decide(ledger, run_id, queued, "cancel")["ok"]
        assert usage() == (cap - 2, 1)
        # One free slot cannot fund a pair. No partial preparation, even of the first slot.
        before = ledger.list_tasks(run_id)
        pair = [("new-1", "explore", "codex", None), ("new-2", "design", "claude-code", None)]
        with pytest.raises(ValueError, match="attempt_budget_cap"):
            _host_prepare_batch(paths, run_id, cap, repo, pair)
        assert ledger.list_tasks(run_id) == before and usage() == (cap - 2, 1)
        _host_checkpoint(run_dir, "active")
        _host_retry(paths, ledger, run_id, cap, tid, "continue")
        assert usage() == (cap - 2, 2)
        _commit(ledger, run_id, tid, paths=paths)
        _commit(ledger, run_id, prepared, paths=paths)
        assert usage() == (cap, 0)
        before = ledger.list_tasks(run_id)
        with pytest.raises(ValueError, match="attempt_budget_cap"):
            _host_prepare_batch(paths, run_id, cap, repo, [("over-cap", "design", "codex", None)])
        assert ledger.list_tasks(run_id) == before and usage() == (cap, 0)

        # Control: the generic runtime alone does not enforce the Crucible cap.
        ungated = json.loads(prepare_task_operation(
            run_id, f"ungated-{cap + 1}", str(repo),
            TaskBrief(role=TaskRole.DESIGN, risk=RiskLevel.MEDIUM, access=AccessMode.READ_ONLY,
                      network_policy="offline", stage_round=1, agent="codex", goal=f"Ungated {cap + 1}"),
            paths=paths,
        ))
        assert ungated["ok"] is True
        _commit(ledger, run_id, ungated["task_id"], paths=paths)
        assert usage() == (cap + 1, 0)
        terminal = _host_checkpoint(run_dir, "finalized" if cap == std_cap else "pivoted")
        with pytest.raises(ValueError, match="terminal state"):
            _host_dispatch_gate(paths, run_id, cap, 1)
        with pytest.raises(ValueError, match="terminal state"):
            _host_checkpoint(run_dir, "blocked")
        assert load_host_state_readonly(run_dir) == terminal


def _reroute_with_history(
    paths: Any, ledger: Ledger, run_id: str, tid: str, background: str, refs: list[str],
) -> tuple[TaskBrief, str]:
    # Seed the pre-migration record after the ledger has assigned the task ID
    # used in the generated artifact names. Run the normal decision path.
    brief = TaskBrief.model_validate_json(ledger.get_task(tid)["brief_json"])
    brief.background, brief.upstream_refs = background, refs
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET brief_json = ? WHERE task_id = ?", (brief.model_dump_json(), tid))
    _commit(ledger, run_id, tid, paths=paths, state=TaskState.FAILED, failure_kind=FailureKind.TIMEOUT)
    receipt = _decide(ledger, run_id, tid, "reroute", reroute_agent="codex", feedback="Retry with all evidence")
    assert receipt["ok"], receipt
    return TaskBrief.model_validate_json(ledger.get_task(tid)["brief_json"]), receipt["handoff_ref"]


def test_runtime_18_handoff_footer_roundtrip_and_provenance(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    repo, run_id = tmp_path / "repo", "crucible-footer"
    repo.mkdir()
    tid = _prep(run_id, "footer", repo, "Preserve feedback", agent="codex")["task_id"]
    handoffs = paths.runs_dir / run_id / "handoffs"
    first = str(handoffs / f"{tid}-a1-abc.md")
    second = str(handoffs / f"{tid}-a2-def.md")
    operator = "Operator notes 审核\n\n[Handoff requirements]\nKeep events.\n\n"
    fake_footer = f"[/oh-bros-handoff:v1 bytes=1 sha256={'0' * 64}]"
    summary = f"反馈 🧪\nline two\n\n{fake_footer}\n\nstill feedback\nFull handoff ref: {first}"
    raw = summary.encode("utf-8")
    assert len(raw) > len(summary)
    digest = hashlib.sha256(first.encode("utf-8") + b"\0" + raw).hexdigest()
    footer = f"[/oh-bros-handoff:v1 bytes={len(raw)} sha256={digest}]"
    replace = task_ops._replace_handoff_background
    wrapped = replace(operator, summary, new_ref=first)
    assert wrapped == f"{operator}\n\n[oh-bros-handoff:v1]\n{summary}\n{footer}"
    assert replace(wrapped, "", prior_ref=first) == operator
    assert replace(replace("", summary, new_ref=first), "", prior_ref=first) == ""
    updated = replace(wrapped, "next\n\nstep", prior_ref=first, new_ref=second)
    assert updated == replace(operator, "next\n\nstep", new_ref=second)
    assert replace(updated, summary, prior_ref=second, new_ref=first) == wrapped

    for prior in (None, "", second):
        assert replace(wrapped, "", prior_ref=prior) == wrapped
    for invalid in (
        footer.replace(f"bytes={len(raw)}", f"bytes={len(summary)}"),
        footer.replace(f"bytes={len(raw)}", "bytes=9999999999999999999999"),
        footer.replace(digest, "f" * 64), footer.replace(":v1", ":v2"),
    ):
        corrupt = wrapped.removesuffix(footer) + invalid
        assert replace(corrupt, "", prior_ref=first) == corrupt
    for corrupt in (wrapped.replace("反馈", "篡改"), wrapped.replace("[oh-bros-handoff:v1]", "[oh-bros-handoff:v2]"),
                    wrapped + "\noperator tail"):
        assert replace(corrupt, "", prior_ref=first) == corrupt

    # Two owned refs are ambiguous, even when one would verify the old envelope.
    brief, new_ref = _reroute_with_history(paths, ledger, run_id, tid, wrapped, [second, first])
    assert brief.background.startswith(wrapped + "\n\n[oh-bros-handoff:v1]\n")
    assert task_ops._strip_prior_handoff(brief.background, new_ref) == wrapped


def test_runtime_19_handoff_legacy_migration_and_operator_refs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    repo, run_id = tmp_path / "repo", "crucible-legacy"
    repo.mkdir()
    run_dir = paths.runs_dir / run_id
    tid = _prep(run_id, "legacy", repo, "Migrate handoff", agent="codex")["task_id"]
    owned = str(run_dir / "handoffs" / f"{tid}-a1-token.md")
    operator = "[Handoff requirements]\nKeep all audit events.\n\n[Reroute handoff constraints]\nPreserve ordering."
    refs = [
        "docs/handoffs/design.md",
        str(paths.runs_dir / "foreign-run" / "handoffs" / Path(owned).name),
        str(run_dir / "handoffs" / "t-foreign-a1-token.md"),
    ]
    for ref in refs:
        assert not task_ops._is_handoff_artifact_ref(ref, run_dir=run_dir, task_id=tid)
    assert task_ops._is_handoff_artifact_ref(owned, run_dir=run_dir, task_id=tid)
    legacy = ("[Reroute Handoff | mode=clean_base | prev_failure=timeout] Previous touched: none. "
              f"Feedback: stale\nsecond line\n\nanother paragraph\nFull handoff ref: {owned}")
    original = f"{operator}\n\n{legacy}\n\nKeep this too."
    expected = operator + "\n\nKeep this too."
    assert task_ops._strip_prior_handoff(original, refs[-1]) == original
    migrated, new_ref = _reroute_with_history(paths, ledger, run_id, tid, original, [*refs, owned])
    assert migrated.upstream_refs == [*refs, new_ref]
    assert task_ops._strip_prior_handoff(migrated.background, new_ref) == expected
    old = str(run_dir / "handoffs" / "old.md")
    assert task_ops._is_handoff_artifact_ref(old, run_dir=run_dir, task_id=tid)
    old_text = f"{operator}\n\n[Handoff old] stale handoff summary\n\nKeep this too."
    assert task_ops._strip_prior_handoff(old_text, old) == expected
    assert task_ops._strip_prior_handoff(old_text, owned) == old_text
    multiline = old_text.replace("old] stale", "old]\nstale")
    assert task_ops._strip_prior_handoff(multiline, old) == multiline


def test_runtime_20_judge_reroute_preserves_rubric_reason_and_terminal_footer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths, ledger, _ = _setup_env(monkeypatch)
    repo, run_id = tmp_path / "repo", "crucible-judge-footer"
    _arena_candidates(paths, ledger, run_id, repo)
    rubric = "Cost\nReliability"
    judge = _prepare_judge(run_id, repo, rubric, extra_instructions="Keep notes.\n\n[Rework Reason]\nCheck cost.")
    tid = judge["task_id"]
    previous_ref = None
    for index, reason in enumerate(("", "Check reliability."), 1):
        _commit(ledger, run_id, tid, paths=paths, state=TaskState.FAILED, failure_kind=FailureKind.TIMEOUT)
        feedback = f"Review again {index}\n\nInclude every criterion."
        receipt = _decide(ledger, run_id, tid, "reroute", reroute_agent="codex", feedback=feedback, rework_reason=reason)
        assert receipt["ok"], receipt
        brief = TaskBrief.model_validate_json(ledger.get_task(tid)["brief_json"])
        assert brief.background == rubric
        ref = receipt["handoff_ref"]
        assert ref != previous_ref and ref in brief.upstream_refs[:-1]
        assert Path(brief.upstream_refs[-1]).name.startswith(f"blind-arena-{_ARENA_GROUP}-")
        assert previous_ref not in brief.upstream_refs
        instructions = brief.extra_instructions
        assert instructions.count("[oh-bros-handoff:v1]") == 1
        assert feedback in instructions and ref in instructions
        assert re.fullmatch(r"\[/oh-bros-handoff:v1 bytes=\d+ sha256=[0-9a-f]{64}\]", instructions.split("\n")[-1])
        assert task_ops._strip_prior_handoff(instructions, ref) == f"Keep notes.\n\n[Rework Reason]\n{reason or 'Check cost.'}"
        previous_ref = ref


def test_runtime_21_prepare_read_only_preserves_git_index(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    paths, _, _ = _setup_env(monkeypatch)
    repo = tmp_path / "repo"
    bench._init_git_repo(repo, {"stat.txt": "same\n", "dirty.txt": "original\n"})
    stat_only = repo / "stat.txt"
    stamp = stat_only.stat()
    os.utime(stat_only, ns=(stamp.st_atime_ns, stamp.st_mtime_ns - 10_000_000_000))
    assert stat_only.stat().st_mtime_ns != stamp.st_mtime_ns
    (repo / "dirty.txt").write_text("edited\n", encoding="utf-8")
    (repo / "new.txt").write_text("new\n", encoding="utf-8")
    index, lock = repo / ".git/index", repo / ".git/index.lock"
    original = index.read_bytes(), index.stat().st_mtime_ns
    git = task_ops._run_git
    calls: list[tuple[list[str], list[str]]] = []

    def observe(cwd: Path, args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        result = git(cwd, args, **kwargs)
        if "status" in args:
            calls.append((args, result.stdout.splitlines()))
        return result

    monkeypatch.setattr(task_ops, "_run_git", observe)
    for locked in (False, True):
        if locked:
            lock.write_bytes(b"another writer\n")
        calls.clear()
        response = json.loads(prepare_task_operation(
            "crucible-index", f"read-{locked}", str(repo),
            TaskBrief(role=TaskRole.DESIGN, goal="Read only", agent="codex", access=AccessMode.READ_ONLY,
                      network_policy="offline", stage_round=1),
            paths=paths,
        ))
        assert response["ok"], response
        assert calls == [(["--no-optional-locks", "status", "--porcelain=v1", "--untracked-files=normal"],
                          [" M dirty.txt", "?? new.txt"])]
        assert "2 uncommitted change(s)" in response["dirty_workspace_warning"]
        assert (index.read_bytes(), index.stat().st_mtime_ns) == original
        if locked:
            assert lock.read_bytes() == b"another writer\n"
        else:
            assert not lock.exists()
