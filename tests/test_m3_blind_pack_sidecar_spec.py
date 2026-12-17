"""M3 Wave 2A: sidecar manifests, prompt stripping, spec scrubbing, sharding, delta packs."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest

from oh_bros.contracts import AccessMode, AcceptanceCriterion, TaskBrief
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality import blind_review as blind
from oh_bros.quality.review_replay import (
    _staleness_reason,
    load_pack_replay_metadata,
    parse_approved_check_specs,
    parse_approved_checks,
    replay_cited_frozen_checks,
)
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.project_contract import compute_review_policy_digest, load_project_contract

RUN = "r-m3-wave2a"
MACHINE_KEYS = {"approved_checks", "approved_check_specs", "target_diff_files", "omitted_files",
                "p0_p1_omitted_files"}


@pytest.fixture
def paths():
    resolved = resolve_paths()
    ensure_dirs(resolved)
    return resolved


def _ledger() -> Ledger:
    return Ledger(resolve_paths().db_path)


def _git(root: Path, *args: str) -> str:
    done = subprocess.run(
        ["git", "-c", "user.name=Test", "-c", "user.email=test@example.com", *args],
        cwd=root, check=True, capture_output=True, text=True, encoding="utf-8",
    )
    return done.stdout.strip()


def _project(tmp_path: Path, contract: dict[str, Any] | None = None) -> Path:
    root = tmp_path / "project"
    (root / "src").mkdir(parents=True)
    (root / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    if contract is not None:
        (root / ".oh-bros.yaml").write_text(json.dumps(contract), encoding="utf-8")
    return root


def _contract(frozen_checks: list[dict[str, Any]] | None = None, *,
              review: dict[str, Any] | None = None) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "version": 1, "hydration": {"mode": "none"},
        "verification": {"frozen_checks": list(frozen_checks or [])},
    }
    if review is not None:
        payload["review"] = review
    return payload


def _prepare_task(ledger: Ledger, root: Path, brief: TaskBrief, *, request_id: str,
                  integrated: bool = False) -> str:
    row, _ = ledger.prepare_task(
        run_id=RUN, request_id=request_id, project_root=str(root), brief=brief,
        agent_id="codex", family="openai", model=None, effort=None,
    )
    task_id = str(row["task_id"])
    if integrated:
        with closing(sqlite3.connect(ledger.db_path)) as conn, conn:
            conn.execute(
                "UPDATE tasks SET integrated=1, state='accepted' WHERE task_id=?",
                (task_id,),
            )
    return task_id


# ── (a) Sidecar manifest + prompt stripping ───────────────────────────────────


def test_sidecar_manifest_and_prompt_stripping_keep_disk_pack_intact(tmp_path, paths):
    checks = [
        {
            "id": f"FZ-{index:03d}",
            "cmd": f"python -m pytest -q tests/test_generated_case_{index:03d}.py --maxfail=1",
            "kind": "behavioral",
        }
        for index in range(120)
    ]
    root = _project(tmp_path, _contract(checks))
    ledger = _ledger()
    ledger.ensure_run(RUN, str(root))
    pack = blind.build_blind_review_pack(
        RUN, target="workspace_diff", ledger=ledger, paths=paths, include_context_pack=False
    )
    manifest_path = pack.manifest_path
    assert manifest_path == pack.pack_path.with_suffix(".manifest.json")
    assert manifest_path is not None and manifest_path.is_file()
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert set(manifest) == {
        "review_target", "diff_sha256", "spec_digest", "contract_spec_digest",
        "review_policy_digest", "integration_state_id", "contract_sha256",
        "target_diff_files", "omitted_files", "p0_p1_omitted_files",
        "approved_checks", "approved_check_specs",
    }

    on_disk = pack.pack_path.read_text(encoding="utf-8")
    assert "approved_checks: " in on_disk and "approved_check_specs: " in on_disk
    inline_meta = blind.parse_blind_review_pack_metadata(pack.pack_path)
    assert parse_approved_checks(inline_meta) == manifest["approved_checks"]
    assert parse_approved_check_specs(inline_meta) == manifest["approved_check_specs"]

    prompt = blind.render_blind_pack_for_prompt(pack.pack_path)
    assert "approved_checks: " not in prompt
    assert "approved_check_specs: " not in prompt
    assert "target_diff_files: " not in prompt
    assert "omitted_files: " not in prompt
    assert "python -m pytest" not in prompt
    assert "approved_check_ids: [\"FZ-000\"" in prompt
    assert len(on_disk) - len(prompt) >= 15_000
    assert "## Observed Diff" in prompt


def test_sidecar_only_pack_hydrates_machine_keys_from_manifest(tmp_path, paths):
    contract = _contract([{"id": "FZ", "cmd": "pytest -q tests/frozen.py"}])
    root = _project(tmp_path, contract)
    ledger = _ledger()
    ledger.ensure_run(RUN, str(root))
    pack = blind.build_blind_review_pack(
        RUN, target="workspace_diff", ledger=ledger, paths=paths, include_context_pack=False
    )
    on_disk = pack.pack_path.read_text(encoding="utf-8")
    filtered = "".join(
        line
        for line in on_disk.splitlines(keepends=True)
        if line.split(":", 1)[0] not in MACHINE_KEYS
    )
    pack.pack_path.write_text(filtered, encoding="utf-8")

    meta = load_pack_replay_metadata(pack.pack_path)
    assert parse_approved_checks(meta) == {"FZ": "pytest -q tests/frozen.py"}
    assert "approved_check_specs" in meta
    assert json.loads(meta["target_diff_files"]) == pack.target_diff_files
    assert meta["contract_sha256"] == pack.contract_sha256


def test_prompt_keeps_compact_p0_p1_omission_hint(tmp_path):
    pack_path = tmp_path / "blind-synthetic.md"
    pack_path.write_text(
        "\n".join(
            [
                "# Blind Review Pack (`run=r-test`, `target=integration`)",
                "review_target: integration",
                "approved_checks: " + json.dumps({"AC-1": "pytest -q", "AC-2": "ruff check"}),
                "approved_check_specs: " + json.dumps({"AC-1": {"cmd": "pytest -q"}}),
                "target_diff_files: " + json.dumps(["src/app.py", "src/hooks.py"]),
                "omitted_files: " + json.dumps(["src/hooks.py"]),
                "p0_p1_omitted_files: " + json.dumps(["src/hooks.py"]),
                "",
                "## Observed Diff",
                "```diff",
                "+value = 2",
                "```",
                "",
            ]
        ),
        encoding="utf-8",
    )
    prompt = blind.render_blind_pack_for_prompt(pack_path)
    assert "approved_check_ids: [\"AC-1\", \"AC-2\"]" in prompt
    assert "omitted_p0_p1_files: [\"src/hooks.py\"]" in prompt
    assert "pytest -q" not in prompt and "ruff check" not in prompt
    assert "+value = 2" in prompt
    assert "approved_check_specs: " in pack_path.read_text(encoding="utf-8")


# ── (b) 8 KB spec cap, scrubbing, threat model ───────────────────────────────


def test_spec_is_capped_at_8kb_and_scrubs_task_ids_and_rounds(tmp_path, paths):
    assert blind._MAX_SPEC_CHARS == 8_000
    root = _project(tmp_path, _contract())
    ledger = _ledger()
    ledger.ensure_run(RUN, str(root))
    padding = " padding" * 220
    brief = TaskBrief(
        goal="Implement t-8b112c7ba5 after round 2 review",
        access=AccessMode.WRITE,
        write_scope=["src/**"],
        acceptance_criteria=[
            AcceptanceCriterion(
                id=f"AC-{index}",
                text=f"t-8b112c7ba5 requirement {index} (r1 review trace){padding}",
            )
            for index in range(12)
        ],
        non_goals=["r3 blind follow-up for t-8b112c7ba5", "plain non-goal"],
    )
    task_id = _prepare_task(ledger, root, brief, request_id="scrub-spec")
    pack = blind.build_blind_review_pack(
        RUN, target=task_id, ledger=ledger, paths=paths, include_context_pack=False
    )
    content = pack.pack_path.read_text(encoding="utf-8")
    start, end = content.index("## Objective & Task Goals"), content.index(
        "## Threat Model & Accepted Risk Scope"
    )
    spec = content[start:end]
    assert len(spec) <= blind._MAX_SPEC_CHARS
    assert "[truncated]" in spec
    assert "t-8b112c7ba5" not in spec
    assert "round 2 review" not in spec and "r1 review" not in spec
    assert "[REDACTED_TASK]" in spec and "[REDACTED_ROUND]" in spec
    assert "- `t-" not in spec


def test_threat_model_section_is_neutral_and_bound_to_contract(tmp_path, paths):
    review = {
        "threat_model": "shared_host",
        "out_of_scope_assumptions": ["Legacy callers keep the old contract."],
    }
    root = _project(tmp_path, _contract(review=review))
    ledger = _ledger()
    ledger.ensure_run(RUN, str(root))
    ledger.record_finding_adjudication(
        RUN,
        finding_key="review.finding.beta",
        disposition="deferred",
        rationale="tracked for the next milestone",
    )
    brief = TaskBrief(goal="Threat-model goal", access=AccessMode.WRITE, write_scope=["src/**"])
    task_id = _prepare_task(ledger, root, brief, request_id="threat-model")

    pack = blind.build_blind_review_pack(
        RUN, target=task_id, ledger=ledger, paths=paths, include_context_pack=False
    )
    content = pack.pack_path.read_text(encoding="utf-8")
    assert "## Threat Model & Accepted Risk Scope" in content
    assert "- **Threat Model**: `shared_host`" in content
    assert "Legacy callers keep the old contract." in content
    assert "- [deferred] review.finding.beta: tracked for the next milestone" in content
    assert "never exempt a real high/blocker finding" in content

    policy = compute_review_policy_digest(load_project_contract(root),
                                          ledger.list_finding_adjudications(RUN))
    assert policy and pack.review_policy_digest == policy
    meta = blind.parse_blind_review_pack_metadata(pack.pack_path)
    assert meta["review_policy_digest"] == policy
    expected_spec = hashlib.sha256(
        f"{pack.spec_digest}\0{pack.contract_sha256}\0{policy}".encode("utf-8")
    ).hexdigest()[:12]
    assert pack.contract_spec_digest == expected_spec
    assert meta["contract_spec_digest"] == expected_spec


# ── (c) Rename-safe selection + byte-sized sharding ──────────────────────────


RENAME_DIFF = (
    "diff --git a/docs/old_name.py b/src/new_name.py\n"
    "similarity index 90%\nrename from docs/old_name.py\nrename to src/new_name.py\n"
    "--- a/docs/old_name.py\n+++ b/src/new_name.py\n@@ -1 +1 @@\n"
    "-old_value = 1\n+new_value = 2\n"
)


def test_select_patch_chunks_keeps_renamed_file_inside_review_paths():
    patches = blind._select_patch_chunks(RENAME_DIFF, ["src/new_name.py"], ["src/**"])
    assert "src/new_name.py" in patches
    assert "+new_value = 2" in patches["src/new_name.py"]
    unrelated = (
        "diff --git a/docs/guide.md b/docs/guide.md\n--- a/docs/guide.md\n"
        "+++ b/docs/guide.md\n@@ -1 +1 @@\n-old\n+new\n"
    )
    assert blind._select_patch_chunks(unrelated, ["docs/guide.md"], ["src/**"]) == {}


def test_plan_review_shards_keeps_rename_pairs_and_flags_oversized():
    old, new = "docs/old.py", "src/renamed.py"
    files = [new, "src/b.py", "src/c.py"]
    sizes = {old: 25_000, new: 30_000, "src/b.py": 10_000, "src/c.py": 10_000}
    plan = blind.plan_review_shards(files, file_patch_bytes=sizes, renames={old: new},
                                    max_files_per_shard=8, max_shard_bytes=48_000)
    assert [old, new] in plan.shards
    assert plan.shard_bytes[plan.shards.index([old, new])] == 55_000
    assert plan.oversized_single_files == [old, new]
    assert plan.oversized_single_file is plan.oversized_single_files
    assert sorted(name for shard in plan.shards for name in shard) == sorted(
        [old, new, "src/b.py", "src/c.py"]
    )
    assert ["src/b.py", "src/c.py"] in plan.shards
    assert plan.shard_bytes[plan.shards.index(["src/b.py", "src/c.py"])] == 20_000

    packed = blind.plan_review_shards(files, file_patch_bytes=sizes, renames={old: new},
                                      max_files_per_shard=8, max_shard_bytes=60_000)
    assert not packed.oversized_single_files
    assert all(len(shard) <= 8 for shard in packed.shards)
    assert any(set(shard) >= {old, new} for shard in packed.shards)
    assert all(0 < size <= 60_000 for size in packed.shard_bytes)


def test_suggest_review_shards_stays_backward_compatible():
    changed = ["docs/guide.md", "src/app.py", "src/hooks_cmd.py", "tests/test_app.py", "zzz.txt"]
    omitted = ["src/hooks_cmd.py", "tests/test_app.py"]
    shards = blind.suggest_review_shards(changed, omitted, max_files_per_shard=2)
    assert shards[0] == ["src/hooks_cmd.py"]
    assert sorted(name for shard in shards for name in shard) == sorted(changed)
    assert all(0 < len(shard) <= 2 for shard in shards)
    assert blind.suggest_review_shards(changed, omitted, max_files_per_shard=2) == shards
    plan = blind.plan_review_shards(changed, omitted, file_patch_bytes={n: 1 for n in changed},
                                    max_files_per_shard=2)
    assert blind.suggest_review_shards(
        changed, omitted, file_patch_bytes={name: 1 for name in changed}, max_files_per_shard=2
    ) == plan.shards


# ── (d) Delta pack standard metadata + replay binding ────────────────────────


def _delta_repo(tmp_path: Path) -> tuple[Path, str]:
    root = tmp_path / "repo"
    (root / "src").mkdir(parents=True)
    (root / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    _git(root, "init")
    _git(root, "add", "--force", ".")
    _git(root, "commit", "-m", "base")
    return root, _git(root, "rev-parse", "HEAD")
def test_git_delta_pack_bundle_emits_full_standard_metadata(tmp_path, paths):
    root, base = _delta_repo(tmp_path)
    ledger = _ledger()
    ledger.ensure_run(RUN, str(root), base_commit=base)
    branch = _git(root, "rev-parse", "--abbrev-ref", "HEAD")
    ledger.set_run_integration_info(RUN, branch=branch, worktree=str(root))
    brief = TaskBrief(
        goal="Fix the delta",
        access=AccessMode.WRITE,
        write_scope=["src/**"],
        acceptance_criteria=[AcceptanceCriterion(id="AC-1", text="fixed", check="pytest -q")],
    )
    _prepare_task(ledger, root, brief, request_id="delta-task", integrated=True)

    (root / "src" / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    _git(root, "commit", "-am", "reviewed state")
    prior = _git(root, "rev-parse", "HEAD")
    (root / "fix.py").write_text("fixed = True\n", encoding="utf-8")
    _git(root, "add", "fix.py")
    _git(root, "commit", "-m", "fix")
    tip = _git(root, "rev-parse", "HEAD")

    pack = blind.build_git_delta_review_pack_bundle(
        ledger, RUN, root, f"git:{prior}", ["[high] prior finding"], paths=paths
    )
    assert pack.pack_path.name.startswith("blind-delta-")
    assert pack.pack_path.is_file()
    assert pack.manifest_path is not None and pack.manifest_path.is_file()
    content = pack.pack_path.read_text(encoding="utf-8")
    assert "+fixed = True" in content and "prior finding" in content
    assert "src/app.py" not in content

    meta = blind.parse_blind_review_pack_metadata(pack.pack_path)
    assert meta["review_target"] == "integration"
    assert meta["integration_state_id"] == f"git:{tip}"
    assert meta["spec_digest"] == blind.compute_spec_digest([brief]) == pack.spec_digest
    assert meta["contract_spec_digest"] == pack.contract_spec_digest
    assert meta["contract_sha256"] == pack.contract_sha256
    assert meta["diff_sha256"] == pack.diff_sha256
    assert json.loads(meta["approved_checks"]) == {"AC-1": "pytest -q"}
    assert "AC-1" in json.loads(meta["approved_check_specs"])
    assert json.loads(meta["target_diff_files"]) == ["fix.py"]
    manifest = json.loads(pack.manifest_path.read_text(encoding="utf-8"))
    assert manifest["review_target"] == "integration"
    assert manifest["spec_digest"] == pack.spec_digest
    assert manifest["contract_spec_digest"] == pack.contract_spec_digest
    assert manifest["approved_checks"] == {"AC-1": "pytest -q"}

    # review_replay.py integration binding accepts the delta pack (no false staleness).
    assert (
        _staleness_reason(
            run_id=RUN,
            review_target="integration",
            ledger=ledger,
            project_root=root,
            paths=paths,
            meta_state=meta["integration_state_id"],
            meta_spec=meta["spec_digest"],
            meta_diff=meta["diff_sha256"],
            meta_target_files=json.loads(meta["target_diff_files"]),
        )
        is None
    )
    # Backward-compatible string API renders the same metadata without requiring write_pack.
    rendered = blind.build_git_delta_review_pack(ledger, RUN, root, f"git:{prior}", [])
    assert "review_target: integration" in rendered
    assert "contract_spec_digest: " in rendered


# ── (e) review_policy_digest drift fails closed ─────────────────────────────


def test_replay_fails_closed_when_review_policy_digest_drifts(tmp_path, paths):
    shared = _contract(
        [{"id": "gate", "cmd": f'"{sys.executable}" -c "print(1)"'}],
        review={"threat_model": "shared_host"},
    )
    root = _project(tmp_path, shared)
    ledger = _ledger()
    ledger.ensure_run(RUN, str(root))
    pinned_policy = compute_review_policy_digest(load_project_contract(root))
    assert pinned_policy

    # The pack was created under `shared_host`; the live contract now downgrades to local trust.
    (root / ".oh-bros.yaml").write_text(
        json.dumps(_contract([{"id": "gate", "cmd": f'"{sys.executable}" -c "print(1)"'}])),
        encoding="utf-8",
    )
    assert compute_review_policy_digest(load_project_contract(root)) == ""

    receipts = replay_cited_frozen_checks(
        run_id=RUN,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected src/app.py:1.",
        findings=[],
        review_verdict="pass",
        review_meta={
            "approved_checks": json.dumps({"gate": f'"{sys.executable}" -c "print(1)"'}),
            "review_policy_digest": pinned_policy,
        },
        ledger=ledger,
        paths=paths,
        project_root=root,
    )
    assert receipts
    assert {receipt.verdict for receipt in receipts} == {"inconclusive"}
    assert all("review_policy_digest" in receipt.excerpt for receipt in receipts)
    assert all(receipt.cmd == "" for receipt in receipts)


# ── (f) M3 R1 blind-review regression coverage ──────────────────────────────


def test_select_patch_chunks_blocks_secret_source_but_keeps_cross_scope_rename():
    secret = (
        "diff --git a/.env b/src/config.example.txt\n"
        "similarity index 90%\nrename from .env\nrename to src/config.example.txt\n"
        "--- a/.env\n+++ b/src/config.example.txt\n@@ -1 +1 @@\n"
        "-TOKEN=old\n+TOKEN=new\n"
    )
    assert blind._select_patch_chunks(secret, ["src/config.example.txt"], ["src/**"]) == {}
    cross_scope = (
        "diff --git a/docs/old.py b/src/new.py\n"
        "similarity index 90%\nrename from docs/old.py\nrename to src/new.py\n"
        "--- a/docs/old.py\n+++ b/src/new.py\n@@ -1 +1 @@\n"
        "-old = 1\n+new = 2\n"
    )
    patches = blind._select_patch_chunks(cross_scope, ["src/new.py"], ["src/**"])
    assert "src/new.py" in patches and "+new = 2" in patches["src/new.py"]


def test_workspace_diff_git_blocks_secret_source_but_keeps_cross_scope_rename(tmp_path):
    root = tmp_path / "rename-repo"
    (root / "docs").mkdir(parents=True)
    (root / "src").mkdir(parents=True)
    (root / ".env").write_text("TOKEN=old\n", encoding="utf-8")
    (root / "docs" / "old.py").write_text("old = 1\n", encoding="utf-8")
    _git(root, "init")
    _git(root, "add", "--force", ".")
    _git(root, "commit", "-m", "base")
    _git(root, "mv", ".env", "src/config.example.txt")
    _git(root, "mv", "docs/old.py", "src/new.py")
    _git(root, "commit", "-m", "renames")

    diff_text, files = blind._workspace_diff_git(root, ["src/**"], "HEAD~1", "HEAD")
    assert "src/new.py" in files
    assert "src/config.example.txt" not in files
    assert "diff --git a/docs/old.py b/src/new.py" in diff_text


def test_delta_pack_populates_families_bytes_and_renames(tmp_path, paths):
    root = tmp_path / "repo"
    (root / "docs").mkdir(parents=True)
    (root / "src").mkdir(parents=True)
    (root / "docs" / "old.py").write_text("old = 1\n", encoding="utf-8")
    (root / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    _git(root, "init")
    _git(root, "add", "--force", ".")
    _git(root, "commit", "-m", "base")
    base = _git(root, "rev-parse", "HEAD")
    ledger = _ledger()
    ledger.ensure_run(RUN, str(root), base_commit=base)
    ledger.set_run_integration_info(
        RUN, branch=_git(root, "rev-parse", "--abbrev-ref", "HEAD"), worktree=str(root)
    )
    brief = TaskBrief(goal="Rename and fix", access=AccessMode.WRITE, write_scope=["src/**"])
    _prepare_task(ledger, root, brief, request_id="delta-rename", integrated=True)

    _git(root, "mv", "docs/old.py", "src/new.py")
    _git(root, "commit", "-m", "rename")
    pack = blind.build_git_delta_review_pack_bundle(
        ledger, RUN, root, f"git:{base}", paths=paths
    )

    assert pack.implementer_families == sorted(["openai"])
    assert pack.renames == {"docs/old.py": "src/new.py"}
    assert pack.file_patch_bytes["src/new.py"] > 0
    plan = blind.plan_review_shards(
        pack.target_diff_files,
        file_patch_bytes=pack.file_patch_bytes,
        renames=pack.renames,
    )
    assert any({"docs/old.py", "src/new.py"} <= set(shard) for shard in plan.shards)


def test_workspace_pack_populates_bytes_and_renames(tmp_path, paths):
    root = tmp_path / "repo"
    (root / "docs").mkdir(parents=True)
    (root / "src").mkdir(parents=True)
    (root / "docs" / "old.py").write_text("old = 1\n", encoding="utf-8")
    (root / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    _git(root, "init")
    _git(root, "add", "--force", ".")
    _git(root, "commit", "-m", "base")
    _git(root, "mv", "docs/old.py", "src/new.py")
    ledger = _ledger()
    ledger.ensure_run(RUN, str(root))

    pack = blind.build_blind_review_pack(
        RUN, target="workspace_diff", ledger=ledger, paths=paths, include_context_pack=False
    )
    assert pack.renames == {"docs/old.py": "src/new.py"}
    assert pack.file_patch_bytes["src/new.py"] > 0
    plan = blind.plan_review_shards(
        pack.target_diff_files,
        file_patch_bytes=pack.file_patch_bytes,
        renames=pack.renames,
    )
    assert any({"docs/old.py", "src/new.py"} <= set(shard) for shard in plan.shards)


def test_delta_pack_fails_closed_when_over_budget(tmp_path, paths):
    root = tmp_path / "repo"
    (root / "src").mkdir(parents=True)
    (root / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    _git(root, "init")
    _git(root, "add", "--force", ".")
    _git(root, "commit", "-m", "base")
    base = _git(root, "rev-parse", "HEAD")
    ledger = _ledger()
    ledger.ensure_run(RUN, str(root), base_commit=base)
    ledger.set_run_integration_info(
        RUN, branch=_git(root, "rev-parse", "--abbrev-ref", "HEAD"), worktree=str(root)
    )
    brief = TaskBrief(goal="Add a hook gate", access=AccessMode.WRITE, write_scope=["src/**"])
    _prepare_task(ledger, root, brief, request_id="delta-budget", integrated=True)

    (root / "src" / "hooks_gate.py").write_text("GATE = True\n" * 5_000, encoding="utf-8")
    _git(root, "add", "src/hooks_gate.py")
    _git(root, "commit", "-m", "huge hook")
    pack = blind.build_git_delta_review_pack_bundle(
        ledger, RUN, root, f"git:{base}", paths=paths, max_chars=4_000
    )

    assert pack.truncated is True
    assert "src/hooks_gate.py" in pack.omitted_files
    assert pack.p0_p1_omitted_files == ["src/hooks_gate.py"]
    content = pack.pack_path.read_text(encoding="utf-8")
    assert "truncated: true" in content
    meta = blind.parse_blind_review_pack_metadata(pack.pack_path)
    assert json.loads(meta["truncated"]) is True
    assert json.loads(meta["omitted_files"]) == pack.omitted_files
    assert json.loads(meta["p0_p1_omitted_files"]) == ["src/hooks_gate.py"]
    manifest = json.loads(pack.manifest_path.read_text(encoding="utf-8"))
    assert manifest["omitted_files"] == pack.omitted_files
    assert manifest["p0_p1_omitted_files"] == ["src/hooks_gate.py"]


def test_replay_detects_empty_policy_drift_and_keeps_legacy_missing_key(tmp_path, paths):
    contract = _contract([{"id": "gate", "cmd": f'"{sys.executable}" -c "print(1)"'}])
    root = _project(tmp_path, contract)
    _git(root, "init")
    _git(root, "add", "--force", ".")
    _git(root, "commit", "-m", "base")
    ledger = _ledger()
    ledger.ensure_run(RUN, str(root))
    assert compute_review_policy_digest(load_project_contract(root)) == ""

    # A pack built under default trust stored `review_policy_digest: ""`; a LATER adjudication
    # changes the live policy and must invalidate that supposedly pinned review.
    ledger.record_finding_adjudication(
        RUN,
        finding_key="review.finding.late",
        disposition="accepted_risk",
        rationale="recorded after the pack was built",
    )
    live_policy = compute_review_policy_digest(
        load_project_contract(root), ledger.list_finding_adjudications(RUN)
    )
    assert live_policy
    receipts = replay_cited_frozen_checks(
        run_id=RUN,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected src/app.py:1.",
        findings=[],
        review_verdict="pass",
        review_meta={
            "approved_checks": json.dumps({"gate": f'"{sys.executable}" -c "print(1)"'}),
            "review_policy_digest": "",
        },
        ledger=ledger,
        paths=paths,
        project_root=root,
    )
    assert receipts
    assert {receipt.verdict for receipt in receipts} == {"inconclusive"}
    assert all("review_policy_digest" in receipt.excerpt for receipt in receipts)
    assert all(receipt.cmd == "" for receipt in receipts)

    # Legacy packs that omit the key entirely keep their historical behavior (no policy check).
    live_sha = blind.compute_live_workspace_diff_sha256(root)
    assert live_sha
    assert (
        _staleness_reason(
            run_id=RUN,
            review_target="workspace_diff",
            ledger=ledger,
            project_root=root,
            paths=paths,
            meta_state="",
            meta_spec="",
            meta_diff=live_sha,
            meta_review_policy_digest=None,
        )
        is None
    )


def test_ac_check_map_emitted_in_standard_and_delta_packs_and_stripped_from_prompt(tmp_path, paths):
    contract = _contract()
    root = _project(tmp_path, contract)
    ledger = _ledger()
    ledger.ensure_run(RUN, str(root))
    brief = TaskBrief(
        goal="Standard pack AC map",
        access=AccessMode.WRITE,
        write_scope=["src/**"],
        acceptance_criteria=[
            AcceptanceCriterion(id="unit", text="works", check="pytest -q"),
            AcceptanceCriterion(id="doc", text="documented"),
        ],
    )
    _prepare_task(ledger, root, brief, request_id="ac-map-standard", integrated=True)
    pack = blind.build_blind_review_pack(
        RUN, target="workspace_diff", ledger=ledger, paths=paths, include_context_pack=False
    )
    assert pack.ac_check_map == {"AC-0001": ["unit"], "AC-0002": []}
    on_disk = pack.pack_path.read_text(encoding="utf-8")
    assert 'ac_check_map: {"AC-0001":["unit"],"AC-0002":[]}' in on_disk
    assert on_disk.index("ac_catalog: ") < on_disk.index("ac_check_map: ")
    manifest_path = pack.manifest_path
    assert manifest_path is not None
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["ac_check_map"] == pack.ac_check_map
    prompt = blind.render_blind_pack_for_prompt(pack.pack_path)
    assert "ac_check_map" not in prompt
    assert "AC-0001" not in prompt or "approved_check_ids:" in prompt

    # Delta pack with non-empty AC catalog also emits the map in both `.md` and manifest.
    delta_root, base = _delta_repo(tmp_path / "delta")
    delta_ledger = _ledger()
    delta_run = "r-m3-ac-map-delta"
    delta_ledger.ensure_run(delta_run, str(delta_root), base_commit=base)
    branch = _git(delta_root, "rev-parse", "--abbrev-ref", "HEAD")
    delta_ledger.set_run_integration_info(delta_run, branch=branch, worktree=str(delta_root))
    delta_brief = TaskBrief(
        goal="Delta pack AC map",
        access=AccessMode.WRITE,
        write_scope=["src/**"],
        acceptance_criteria=[AcceptanceCriterion(id="AC-1", text="fixed", check="pytest -q")],
    )
    delta_row, _ = delta_ledger.prepare_task(
        run_id=delta_run, request_id="ac-map-delta", project_root=str(delta_root),
        brief=delta_brief, agent_id="codex", family="openai", model=None, effort=None,
    )
    with closing(sqlite3.connect(delta_ledger.db_path)) as conn, conn:
        conn.execute(
            "UPDATE tasks SET integrated=1, state='accepted' WHERE task_id=?",
            (str(delta_row["task_id"]),),
        )
    (delta_root / "src" / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    _git(delta_root, "commit", "-am", "delta change")
    delta_pack = blind.build_git_delta_review_pack_bundle(
        delta_ledger, delta_run, delta_root, f"git:{base}", paths=paths
    )
    assert delta_pack.ac_check_map == {"AC-0001": ["AC-1"]}
    delta_content = delta_pack.pack_path.read_text(encoding="utf-8")
    assert 'ac_check_map: {"AC-0001":["AC-1"]}' in delta_content
    delta_manifest = json.loads(
        (delta_pack.manifest_path or delta_pack.pack_path.with_suffix(".manifest.json")).read_text(
            encoding="utf-8"
        )
    )
    assert delta_manifest["ac_check_map"] == delta_pack.ac_check_map
    delta_prompt = blind.render_blind_pack_for_prompt(delta_pack.pack_path)
    assert "ac_check_map" not in delta_prompt

    # Empty-catalog delta keeps the map absent from both `.md` and manifest.
    empty_brief = TaskBrief(goal="No ACs", access=AccessMode.WRITE, write_scope=["src/**"])
    empty_root, empty_base = _delta_repo(tmp_path / "delta-empty")
    empty_ledger = _ledger()
    empty_run = "r-m3-ac-map-empty"
    empty_ledger.ensure_run(empty_run, str(empty_root), base_commit=empty_base)
    empty_branch = _git(empty_root, "rev-parse", "--abbrev-ref", "HEAD")
    empty_ledger.set_run_integration_info(empty_run, branch=empty_branch, worktree=str(empty_root))
    empty_row, _ = empty_ledger.prepare_task(
        run_id=empty_run, request_id="ac-map-empty", project_root=str(empty_root),
        brief=empty_brief, agent_id="codex", family="openai", model=None, effort=None,
    )
    with closing(sqlite3.connect(empty_ledger.db_path)) as conn, conn:
        conn.execute(
            "UPDATE tasks SET integrated=1, state='accepted' WHERE task_id=?",
            (str(empty_row["task_id"]),),
        )
    (empty_root / "src" / "app.py").write_text("VALUE = 3\n", encoding="utf-8")
    _git(empty_root, "commit", "-am", "empty delta")
    empty_pack = blind.build_git_delta_review_pack_bundle(
        empty_ledger, empty_run, empty_root, f"git:{empty_base}", paths=paths
    )
    assert empty_pack.ac_check_map == {}
    assert "ac_check_map" not in empty_pack.pack_path.read_text(encoding="utf-8")
    empty_manifest = json.loads(
        (empty_pack.manifest_path or empty_pack.pack_path.with_suffix(".manifest.json")).read_text(
            encoding="utf-8"
        )
    )
    assert "ac_check_map" not in empty_manifest


def test_target_diff_files_null_and_oversized_set_truncated(tmp_path: Path) -> None:
    pack = tmp_path / "blind-target-files.md"
    pack.write_text("# Blind\nreview_target: integration\n\nbody\n", encoding="utf-8")
    manifest = blind.pack_manifest_path(pack)
    manifest.write_text(json.dumps({"target_diff_files": None}), encoding="utf-8")
    meta = blind.parse_blind_review_pack_metadata(pack, max_stream_bytes=10_000)
    assert meta.get("target_diff_files_truncated") == "true"
    assert "target_diff_files" not in meta
    assert meta.get("truncated") == "true"

    huge = "z" * 400
    pack.write_text(
        "\n".join([
            "# Blind",
            "review_target: integration",
            f'target_diff_files: ["{huge}"]',
            "",
            "body",
        ]),
        encoding="utf-8",
    )
    manifest.unlink()
    meta = blind.parse_blind_review_pack_metadata(pack, max_stream_bytes=80)
    assert meta.get("target_diff_files_truncated") == "true"
    assert "target_diff_files" not in meta
    assert meta.get("truncated") == "true"


def test_manifest_duplicate_keys_and_explicit_null_fail_closed(tmp_path):
    from oh_bros.quality.review_pack_meta import parse_approved_check_specs_state

    pack = tmp_path / "blind-manifest-strict.md"
    pack.write_text("# Blind\nreview_target: integration\n\nbody\n", encoding="utf-8")
    manifest = blind.pack_manifest_path(pack)
    manifest.write_text(
        '{"approved_checks": {"A": "pytest", "A": "other"}, '
        '"approved_check_specs": {"A": {"cmd": "pytest", "mode": "must_pass", "kind": ""}}}',
        encoding="utf-8",
    )
    meta = blind.parse_blind_review_pack_metadata(pack, max_stream_bytes=10_000)
    assert meta.get("approved_checks_truncated") == "true"
    assert meta.get("approved_check_specs_truncated") == "true"
    assert "approved_checks" not in meta and "approved_check_specs" not in meta

    manifest.write_text(
        json.dumps({"approved_checks": {"A": "pytest"}, "approved_check_specs": None}),
        encoding="utf-8",
    )
    meta = blind.parse_blind_review_pack_metadata(pack, max_stream_bytes=10_000)
    assert json.loads(meta["approved_checks"]) == {"A": "pytest"}
    assert meta.get("approved_check_specs_truncated") == "true"
    assert "approved_check_specs" not in meta
    assert parse_approved_check_specs_state(meta).state == "invalid"

    manifest.write_bytes(b'{"approved_checks": "\xff"}')
    meta = blind.parse_blind_review_pack_metadata(pack, max_stream_bytes=10_000)
    assert meta.get("approved_checks_truncated") == "true"
    assert "approved_checks" not in meta


def _delta_with_task(tmp_path: Path, run_id: str, request_id: str):
    root, base = _delta_repo(tmp_path)
    ledger = _ledger()
    ledger.ensure_run(run_id, str(root), base_commit=base)
    branch = _git(root, "rev-parse", "--abbrev-ref", "HEAD")
    ledger.set_run_integration_info(run_id, branch=branch, worktree=str(root))
    brief = TaskBrief(
        goal="Delta proof", access=AccessMode.WRITE, write_scope=["src/**"],
        acceptance_criteria=[AcceptanceCriterion(id="AC-1", text="fixed", check="pytest -q")],
    )
    row, _ = ledger.prepare_task(
        run_id=run_id, request_id=request_id, project_root=str(root), brief=brief,
        agent_id="codex", family="openai", model=None, effort=None,
    )
    with closing(sqlite3.connect(ledger.db_path)) as conn, conn:
        conn.execute(
            "UPDATE tasks SET integrated=1, state='accepted' WHERE task_id=?",
            (str(row["task_id"]),),
        )
    (root / "src" / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    _git(root, "commit", "-am", "delta")
    return ledger, root, base


def test_delta_regression_proof_redacts_task_ids(tmp_path, paths):
    run_id = "r-m3-delta-redact"
    ledger, root, base = _delta_with_task(tmp_path, run_id, "delta-redact")
    ledger.record_integration_verification(
        run_id, integration_state_id="git:historical", spec_digest="digest", passed=True,
        checks=[{
            "id": "t-0123456789:spec-unit", "cmd": "pytest -q", "exit_code": 0, "excerpt": "ok",
        }],
    )
    pack = blind.build_git_delta_review_pack_bundle(
        ledger, run_id, root, f"git:{base}", paths=paths
    )
    proof = pack.pack_path.read_text(encoding="utf-8").split("## Red-to-Green Regression Proof", 1)[1]
    proof = proof.split("##", 1)[0]
    assert "t-0123456789" not in proof
    assert "[REDACTED_TASK]:spec-unit" in proof


def test_delta_pack_rejects_when_overhead_exceeds_max_chars(tmp_path, paths):
    run_id = "r-m3-delta-overhead"
    ledger, root, base = _delta_with_task(tmp_path, run_id, "delta-overhead")
    with pytest.raises(ValueError, match="delta review pack overhead exceeds max_chars budget"):
        blind.build_git_delta_review_pack(
            ledger, run_id, root, f"git:{base}", paths=paths, max_chars=64
        )
