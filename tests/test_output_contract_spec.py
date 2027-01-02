"""Offline checks for the installed host guidance and the maintenance examples."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "plugins/oh-bros"
INSTALLED = ROOT / "src/oh_bros/assets/plugin"
SPEC = ROOT / "docs/dev/output-ux/spec.md"
SKILLS = ("orchestrate", "review", "bugfix", "interrogate", "how", "why", "arena", "forge", "crucible")
RULES = "rules/AGENTS.md"
BACKSTAGE = (
    "task_id", "lane", "risk_static", "ratchet_events", "lease_token", "worktree_path",
    "S7", "A1", "A3", "A8", "T4", "flagship", "xhigh",
    "host_cli_used", "host_cli_stage", "host_cli_agent_id", "host_cli_won_base",
    "f_ext_count", "h_cli_count", "f_tot_count", "judge_excluded_families",
    "s2_non_host_completed", "s2_unseen_external_count", "depth_clamped_reason", "spec_redacted",
)
# ASCII boundaries catch identifiers adjacent to Chinese without matching "plane" or "A10".
FORBIDDEN = re.compile(r"\b(?:" + "|".join(BACKSTAGE) + r")\b", re.ASCII | re.IGNORECASE)


@pytest.mark.parametrize("rel", [RULES, *(f"skills/bros-{name}/SKILL.md" for name in SKILLS)])
def test_installed_host_contract(rel: str) -> None:
    raw = (SOURCE / rel).read_bytes()
    assert raw == (INSTALLED / rel).read_bytes()
    assert b"\r" not in raw and raw.endswith(b"\n")
    text = raw.decode("utf-8")
    if rel == RULES:
        assert len(raw) <= 2600
        assert "**Host reply (explicit Oh-Bros only, user language):**" in text
        return

    if rel == "skills/bros-orchestrate/SKILL.md":
        assert len(raw) <= 7200
    if rel == "skills/bros-review/SKILL.md":
        assert len(raw) <= 3200

    assert any("`summary`" in line and "中文" in line for line in text.splitlines())
    _, marker, reply = text.partition("**Host reply only (user language):**")
    assert marker
    reply = " ".join(reply.partition("**Worker evidence (internal/L2)**")[0].split())
    assert re.search(r"No inline [^.]*\bcall chains\b", reply)
    assert "verified OB-" in reply
    if rel == "skills/bros-forge/SKILL.md":
        assert len(raw) <= 12000
    if rel == "skills/bros-crucible/SKILL.md":
        assert len(raw) <= 10000
        assert "assumption:" in reply
    if rel in {"skills/bros-forge/SKILL.md", "skills/bros-crucible/SKILL.md"}:
        for cue in ("open questions", "path:line", "diff", "MISSION.md"):
            assert cue in reply
    if rel in {"skills/bros-orchestrate/SKILL.md", "skills/bros-review/SKILL.md"}:
        assert re.search(r'Bad: "[^"]+" Good: "[^"]+"', reply)


def test_first_reply_template_table_covers_all_skills() -> None:
    spec = SPEC.read_text(encoding="utf-8")
    _, heading, rest = spec.partition("\n## 九个技能的首答模板\n")
    assert heading
    section = rest.partition("\n## ")[0]
    rows = re.findall(r"^\| (bros-[a-z-]+) \| [^|\n]+ \| [^|\n]+ \|$", section, re.MULTILINE)
    assert sorted(rows) == sorted(f"bros-{name}" for name in SKILLS)


def test_l1_examples_exclude_backstage_tokens() -> None:
    spec = SPEC.read_bytes().decode("utf-8")
    samples = re.findall(r"^```l1\n(.+?)\n```$", spec, re.MULTILINE | re.DOTALL)
    assert len(samples) == 4
    for sample in samples:
        assert sample.strip()
        assert not FORBIDDEN.findall(sample), sample


@pytest.mark.parametrize("token", BACKSTAGE)
def test_l1_rejects_backstage_token(token: str) -> None:
    assert FORBIDDEN.findall(f"已检查{token}，暂未交付。") == [token]
