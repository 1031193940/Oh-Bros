from pathlib import Path


def test_orchestrate_skill_parity_and_on_demand_paging() -> None:
    root = Path(__file__).resolve().parents[1]
    source = (root / "src/oh_bros/assets/plugin/skills/bros-orchestrate/SKILL.md").read_bytes()
    assert source == (root / "plugins/oh-bros/skills/bros-orchestrate/SKILL.md").read_bytes()
    assert len(source) <= 7200 and b"\r" not in source
    text = source.decode("utf-8")
    assert all(token in text for token in ('view="focus"', 'view="recovery"', "expected_sha256"))
    assert "Page `oh_bros_artifact` until `next_offset` is null." not in text
