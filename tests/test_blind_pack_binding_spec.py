"""M4 Wave 2: replay paths, check-spec binding, AC check maps, prompt blinding."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

from oh_bros.contracts import AcceptanceCriterion, AccessMode, ProjectContract, TaskBrief
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality import blind_review as blind
from oh_bros.storage.sqlite_ledger import Ledger


def _contract(
    *,
    replay_paths: list[str] | None = None,
    frozen_checks: list[dict[str, object]] | None = None,
    path_gates: list[dict[str, object]] | None = None,
) -> ProjectContract:
    verification: dict[str, object] = {
        "replay_paths": list(replay_paths or []),
        "frozen_checks": list(frozen_checks or []),
        "path_gates": list(path_gates or []),
    }
    return ProjectContract.model_validate({"verification": verification})


def _brief(
    *criteria: AcceptanceCriterion,
    frozen_paths: list[str] | None = None,
) -> TaskBrief:
    return TaskBrief(
        goal="binding",
        access=AccessMode.WRITE,
        write_scope=["src/**"],
        acceptance_criteria=list(criteria),
        frozen_paths=list(frozen_paths or []),
    )


def _ac(
    ac_id: str,
    text: str,
    check: str | None,
    *,
    mode: str | None = None,
    kind: str | None = None,
) -> AcceptanceCriterion:
    return AcceptanceCriterion(
        id=ac_id, text=text, check=check, mode=mode, kind=kind  # type: ignore[arg-type]
    )


# ── F09/F10: effective replay_paths ─────────────────────────────────────────


def test_replay_paths_resolution_override_and_scope() -> None:
    contract = _contract(
        replay_paths=["src/**"],
        frozen_checks=[
            {"id": "FZ", "cmd": "pytest fz", "frozen_paths": ["tests/fz/**"]},
            {
                "id": "OV",
                "cmd": "pytest ov",
                "frozen_paths": ["tests/ov/**"],
                "replay_paths": ["lib/**"],
            },
            {"id": "UNB", "cmd": "pytest unb", "frozen_paths": ["tests/unb/**"]},
        ],
        path_gates=[
            {
                "id": "PG-IN",
                "paths": ["src/**"],
                "cmd": "gate-in",
                "frozen_paths": ["tests/pg/**"],
            }
        ],
    )
    brief_a = _brief(
        _ac("AC-1", "a", "pytest unit"),
        _ac("FZ", "same as project", "pytest fz"),
        frozen_paths=["tests/a/**"],
    )
    brief_b = _brief(_ac("AC-2", "b", "pytest other"), frozen_paths=["tests/b/**"])

    task_specs = blind._task_scoped_approved_check_specs(brief_a, contract, ["src/app.py"])
    assert task_specs["FZ"]["replay_paths"] == sorted(["src/**", "tests/fz/**", "tests/a/**"])
    assert task_specs["OV"]["replay_paths"] == sorted(["lib/**", "tests/ov/**"])
    assert task_specs["UNB"]["replay_paths"] == sorted(["src/**", "tests/unb/**"])
    assert task_specs["AC-1"]["replay_paths"] == sorted(["src/**", "tests/a/**"])
    assert task_specs["PG-IN"]["replay_paths"] == sorted(["src/**", "tests/pg/**"])

    pairs = [("t-aaaaaaaaaa", brief_a), ("t-bbbbbbbbbb", brief_b)]
    merged_specs = blind._merged_approved_check_specs(pairs, contract, ["src/app.py"])
    assert merged_specs["AC-1"]["replay_paths"] == sorted(["src/**", "tests/a/**"])
    assert "tests/b/**" not in merged_specs["AC-1"]["replay_paths"]
    assert merged_specs["AC-2"]["replay_paths"] == sorted(["src/**", "tests/b/**"])
    assert merged_specs["PG-IN"]["replay_paths"] == sorted(["src/**", "tests/pg/**"])

    # Helper returns exactly the frozen patterns unioned for a bounded check.
    assert blind.resolve_required_frozen_paths_for_check(
        "FZ", task_specs["FZ"], contract, [("t-aaaaaaaaaa", brief_a)], ["src/app.py"],
        task_scoped=True,
    ) == sorted(["tests/fz/**", "tests/a/**"])
    assert blind.resolve_required_frozen_paths_for_check(
        "AC-1", merged_specs["AC-1"], contract, pairs, ["src/app.py"]
    ) == ["tests/a/**"]
    assert blind.resolve_required_frozen_paths_for_check(
        "AC-2", merged_specs["AC-2"], contract, pairs, ["src/app.py"]
    ) == ["tests/b/**"]


def test_replay_paths_empty_base_stays_exact_three_keys_without_frozen_union() -> None:
    contract = _contract(
        frozen_checks=[{"id": "FZ", "cmd": "frozen-cmd", "frozen_paths": ["tests/**"]}],
        path_gates=[
            {"id": "PG-IN", "paths": ["src/**"], "cmd": "gate-in", "frozen_paths": ["tests/pg/**"]}
        ],
    )
    brief = _brief(
        _ac("unit", "u", "pytest unit"),
        frozen_paths=["tests/unit/**"],
    )
    task_specs = blind._task_scoped_approved_check_specs(brief, contract, ["src/app.py"])
    assert set(task_specs["FZ"]) == {"cmd", "mode", "kind"}
    assert set(task_specs["PG-IN"]) == {"cmd", "mode", "kind"}
    assert set(task_specs["unit"]) == {"cmd", "mode", "kind"}
    assert task_specs["FZ"] == {"cmd": "frozen-cmd", "mode": "no_regression", "kind": ""}
    pairs = [("t-aaaaaaaaaa", brief)]
    merged_specs = blind._merged_approved_check_specs(pairs, contract, ["src/app.py"])
    assert set(merged_specs["FZ"]) == {"cmd", "mode", "kind"}
    assert set(merged_specs["unit"]) == {"cmd", "mode", "kind"}
    assert blind.resolve_required_frozen_paths_for_check(
        "FZ", merged_specs["FZ"], contract, pairs, ["src/app.py"]
    ) == []


def test_conflicting_replay_paths_between_equivalent_project_sources_raises() -> None:
    contract = _contract(
        frozen_checks=[{"id": "same", "cmd": "pytest", "replay_paths": ["src/**"]}],
        path_gates=[
            {"id": "same", "paths": ["src/**"], "cmd": "pytest", "replay_paths": ["tests/**"]}
        ],
    )
    with pytest.raises(ValueError, match="conflicting replay_paths for check: same"):
        blind._merged_approved_check_specs([], contract, ["src/app.py"])
    brief = _brief()
    with pytest.raises(ValueError, match="conflicting replay_paths for check: same"):
        blind._task_scoped_approved_check_specs(brief, contract, ["src/app.py"])


# ── F17: mode preservation + conflict detection ─────────────────────────────


def test_colliding_spec_unit_preserves_must_pass_mode() -> None:
    pairs = [
        ("t-aaaaaaaaaa", _brief(_ac("spec-unit", "same", "pytest -q a"))),
        ("t-bbbbbbbbbb", _brief(_ac("spec-unit", "same", "pytest -q b"))),
    ]
    specs = blind._merged_approved_check_specs(pairs, _contract(), [])
    namespaced = "t-bbbbbbbbbb:spec-unit"
    assert specs["spec-unit"]["cmd"] == "pytest -q a"
    assert specs[namespaced]["cmd"] == "pytest -q b"
    assert specs["spec-unit"]["mode"] == "must_pass"
    assert specs[namespaced]["mode"] == "must_pass"


def test_integrator_collision_rename_pins_must_pass_mode() -> None:
    from oh_bros.check_rules import resolve_check_mode
    from oh_bros.workspace.integrator import _collect_integration_checks

    writers = [
        ({"task_id": "t-aaaaaaaaaa"}, _brief(_ac("spec-unit", "a", "pytest -q a"))),
        ({"task_id": "t-bbbbbbbbbb"}, _brief(_ac("spec-unit", "b", "pytest -q b"))),
    ]
    checks, _frozen = _collect_integration_checks(writers, _contract(), changed_files=[])
    namespaced = next(ac for ac in checks if ac.id == "t-bbbbbbbbbb:spec-unit")
    assert namespaced.mode == "must_pass"
    resolved = {ac.id: resolve_check_mode(ac.id, ac.mode) for ac in checks}
    assert resolved["spec-unit"] == "must_pass"
    assert resolved["t-bbbbbbbbbb:spec-unit"] == "must_pass"


def test_expect_red_namespaced_preserves_expect_red_mode() -> None:
    pairs = [
        (
            "t-aaaaaaaaaa",
            _brief(_ac("red-check", "same", "pytest -q red-a", mode="expect_red")),
        ),
        (
            "t-bbbbbbbbbb",
            _brief(_ac("red-check", "same", "pytest -q red-b", mode="expect_red")),
        ),
    ]
    specs = blind._merged_approved_check_specs(pairs, _contract(), [])
    namespaced = "t-bbbbbbbbbb:red-check"
    assert specs["red-check"]["mode"] == "expect_red"
    assert specs[namespaced]["mode"] == "expect_red"
    assert blind._merged_approved_checks(pairs, _contract(), []) == {}

    # A normal check with the same id forces the expect_red source to be namespaced too.
    mixed_pairs = [
        ("t-aaaaaaaaaa", _brief(_ac("unit", "normal", "pytest normal", mode="must_pass"))),
        (
            "t-bbbbbbbbbb",
            _brief(_ac("unit", "red", "pytest red", mode="expect_red")),
        ),
    ]
    mixed = blind._merged_approved_check_specs(mixed_pairs, _contract(), [])
    assert mixed["unit"]["mode"] == "must_pass"
    assert mixed["t-bbbbbbbbbb:unit"]["mode"] == "expect_red"


def test_conflicting_same_task_and_post_namespace_collisions_raise() -> None:
    conflicting = _brief(
        _ac("unit", "one", "pytest -q one"),
        _ac("unit", "two", "pytest -q two"),
    )
    with pytest.raises(ValueError, match="project_check_id_conflict: unit"):
        blind._task_scoped_approved_check_specs(conflicting, _contract(), [])

    task_b = "t-bbbbbbbbbb"
    pairs = [
        (
            "t-aaaaaaaaaa",
            _brief(
                _ac(f"{task_b}:unit", "literal", "pytest -q literal"),
                _ac("unit", "first", "pytest -q first"),
            ),
        ),
        (task_b, _brief(_ac("unit", "second", "pytest -q second"))),
    ]
    with pytest.raises(ValueError, match=f"project_check_id_conflict: {task_b}:unit"):
        blind._merged_approved_check_specs(pairs, _contract(), [])


# ── F18/F19: multi-valued ac_check_map + kind matching ──────────────────────


def test_ac_check_map_is_multi_valued_for_same_ac_different_modes() -> None:
    pairs = [
        (
            "t-aaaaaaaaaa",
            _brief(_ac("unit", "same text", "pytest -q", mode="no_regression")),
        ),
        (
            "t-bbbbbbbbbb",
            _brief(_ac("unit", "same text", "pytest -q", mode="must_pass")),
        ),
    ]
    contract = _contract()
    specs, attribution = blind._merged_approved_check_specs_with_attribution(
        pairs, contract, []
    )
    rows, catalog, check_map = blind.build_ac_check_map_for_pairs(
        pairs, specs, source_check_ids=attribution
    )
    assert len(rows) == 1 and catalog == [{"id": "AC-0001", "bytes": len(rows[0].encode())}]
    assert check_map == {"AC-0001": sorted(["unit", "t-bbbbbbbbbb:unit"])}
    assert len(specs) == 2
    reconstructed = blind.reconstruct_ac_bindings(pairs, contract, [], specs)
    assert reconstructed == (rows, catalog, check_map)
    # Pure declarative criteria map to an empty check list.
    declarative = [("t-cccccccccc", _brief(_ac("doc", "write docs", None)))]
    _rows, _catalog, dec_map = blind.build_ac_check_map_for_pairs(declarative, specs)
    assert dec_map == {"AC-0001": []}


def test_ac_check_map_kind_matching_empty_wildcard_and_explicit_mismatch() -> None:
    brief = _brief(_ac("unit", "text", "pytest -q", mode="must_pass", kind=None))
    pairs = [("t-aaaaaaaaaa", brief)]
    for kind in ("behavioral", "static"):
        specs = {"unit": {"cmd": "pytest -q", "mode": "must_pass", "kind": kind}}
        _rows, _catalog, check_map = blind.build_ac_check_map_for_pairs(pairs, specs)
        assert check_map == {"AC-0001": ["unit"]}
    explicit = _brief(_ac("unit", "text", "pytest -q", mode="must_pass", kind="static"))
    with pytest.raises(ValueError, match=r"cannot map executable criterion AC-0001 \(unit\)"):
        blind.build_ac_check_map_for_pairs(
            [("t-aaaaaaaaaa", explicit)],
            {"unit": {"cmd": "pytest -q", "mode": "must_pass", "kind": "behavioral"}},
        )
    # Project frozen check supplies kind=behavioral while the equivalent brief AC has no kind.
    contract = _contract(
        frozen_checks=[{
            "id": "unit",
            "cmd": "pytest -q",
            "mode": "must_pass",
            "kind": "behavioral",
        }]
    )
    specs, attribution = blind._merged_approved_check_specs_with_attribution(
        pairs, contract, []
    )
    assert specs["unit"]["kind"] == "behavioral"
    _rows, _catalog, mapped = blind.build_ac_check_map_for_pairs(
        pairs, specs, source_check_ids=attribution
    )
    assert mapped == {"AC-0001": ["unit"]}


def test_reconstruct_binds_only_canonical_id_and_rejects_renamed_spec() -> None:
    task_id = "t-aaaaaaaaaa"
    pairs = [(task_id, _brief(
        _ac("unit", "same", "pytest -q", mode="must_pass"),
        frozen_paths=["tests/unit/**"],
    ))]
    contract = _contract(replay_paths=["src/**"])
    files = ["src/app.py"]
    expected, attribution = blind._merged_approved_check_specs_with_attribution(
        pairs, contract, files
    )
    renamed = f"{task_id}:unit"
    assert blind.resolve_required_frozen_paths_for_check(
        renamed, expected["unit"], contract, pairs, files
    ) == []
    assert blind.resolve_required_frozen_paths_for_check(
        "unit", expected["unit"], contract, pairs, files
    ) == ["tests/unit/**"]
    with pytest.raises(ValueError, match=r"cannot map executable criterion AC-0001 \(unit\)"):
        blind.reconstruct_ac_bindings(pairs, contract, files, {renamed: dict(expected["unit"])})
    _rows, _catalog, bound = blind.reconstruct_ac_bindings(
        pairs, contract, files, {**expected, renamed: dict(expected["unit"])}
    )
    assert bound == {"AC-0001": ["unit"]}
    with pytest.raises(ValueError, match=r"cannot map executable criterion AC-0001 \(unit\)"):
        blind._build_ac_check_map(
            pairs, expected, source_check_ids=attribution,
            strict_attribution=True, expected_specs={},
        )
    _rows, _catalog, legacy = blind._build_ac_check_map(
        pairs, {renamed: dict(expected["unit"])}
    )
    assert legacy == {"AC-0001": [renamed]}


# ── F11: truncation flags ───────────────────────────────────────────────────


def test_scan_pack_emits_truncation_flags_for_all_machine_fields(tmp_path: Path) -> None:
    huge = "x" * 900
    pack = tmp_path / "blind-flags.md"
    pack.write_text(
        "\n".join([
            "# Blind",
            "review_target: integration",
            'approved_checks: {"A":"cmd"}',
            f'approved_check_specs: {{"A":{{"cmd":"{huge}"}}}}',
            f'ac_catalog: [{{"id":"AC-0001","bytes":1}},"{huge}"]',
            f'ac_check_map: {{"AC-0001":["{huge}"]}}',
            "",
            "body",
        ]),
        encoding="utf-8",
    )
    meta = blind.parse_blind_review_pack_metadata(pack, max_stream_bytes=200)
    assert meta["approved_checks"] == '{"A":"cmd"}'
    assert "approved_checks_truncated" not in meta
    assert meta["approved_check_specs_truncated"] == "true"
    assert meta["ac_catalog_truncated"] == "true"
    assert meta["ac_check_map_truncated"] == "true"
    assert meta["truncated"] == "true"
    assert "approved_check_specs" not in meta and "ac_catalog" not in meta
    assert "ac_check_map" not in meta


def test_inline_truncation_is_not_overwritten_by_manifest(tmp_path: Path) -> None:
    pack = tmp_path / "blind-manifest-skip.md"
    huge = "y" * 1500
    pack.write_text(
        "\n".join([
            "# Blind",
            "review_target: integration",
            'approved_checks: {"A":"cmd"}',
            f'approved_check_specs: {{"A":{{"cmd":"{huge}"}}}}',
            f'ac_check_map: {{"AC-0001":["{huge}"]}}',
            "",
            "body",
        ]),
        encoding="utf-8",
    )
    manifest = blind.pack_manifest_path(pack)
    manifest.write_text(
        json.dumps({
            "approved_checks": {"A": "cmd"},
            "approved_check_specs": {"A": {"cmd": "cmd", "mode": "must_pass", "kind": ""}},
            "ac_check_map": {"AC-0001": ["A"]},
        }),
        encoding="utf-8",
    )
    meta = blind.parse_blind_review_pack_metadata(pack, max_stream_bytes=400)
    assert meta["approved_checks"] == '{"A":"cmd"}'
    assert meta["approved_check_specs_truncated"] == "true"
    assert meta["ac_check_map_truncated"] == "true"
    assert "approved_check_specs" not in meta and "ac_check_map" not in meta


# ── F20: approved_check_ids blinding ────────────────────────────────────────


def _prompt_pack(tmp_path: Path, name: str, lines: list[str]) -> Path:
    pack = tmp_path / name
    pack.write_text("\n".join(["# Blind", *lines, "", "## Observed Diff", "```diff", "+x", "```", ""]), encoding="utf-8")
    return pack


def test_prompt_blinds_namespaced_check_ids_via_valid_map(tmp_path: Path) -> None:
    pack = _prompt_pack(tmp_path, "blind-blind-map.md", [
        'approved_checks: {"t-0123456789:unit":"pytest -q","FZ":"ruff check"}',
        'ac_check_map: {"AC-0001":["t-0123456789:unit"]}',
    ])
    prompt = blind.render_blind_pack_for_prompt(pack)
    assert 'approved_check_ids: ["AC-0001", "FZ"]' in prompt
    assert "t-0123456789" not in prompt
    raw = pack.read_text(encoding="utf-8")
    assert "t-0123456789:unit" in raw


@pytest.mark.parametrize(
    "extra_lines",
    [
        [],
        ["ac_check_map_truncated: true"],
        ['ac_check_map: {"AC-0001":'],
    ],
)
def test_prompt_hides_unmapped_namespaced_ids_and_never_claims_empty(
    tmp_path: Path, extra_lines: list[str]
) -> None:
    pack = _prompt_pack(tmp_path, "blind-hidden.md", [
        'approved_checks: {"t-0123456789:unit":"pytest -q"}',
        *extra_lines,
    ])
    prompt = blind.render_blind_pack_for_prompt(pack)
    assert "t-0123456789" not in prompt
    assert 'approved_check_ids: []' not in prompt
    assert "Approved check IDs unavailable (mapping truncated/invalid)" in prompt
    assert "t-0123456789:unit" in pack.read_text(encoding="utf-8")


def test_prompt_keeps_normal_ids_when_namespaced_id_hidden(tmp_path: Path) -> None:
    pack = _prompt_pack(tmp_path, "blind-mixed.md", [
        'approved_checks: {"t-0123456789:unit":"pytest -q","FZ":"ruff check"}',
    ])
    prompt = blind.render_blind_pack_for_prompt(pack)
    assert 'approved_check_ids: ["FZ"]' in prompt
    assert "t-0123456789" not in prompt
    assert "Approved check IDs unavailable" not in prompt


def test_prompt_projects_raw_id_colliding_with_blind_label(tmp_path: Path) -> None:
    pack = _prompt_pack(tmp_path, "blind-collide.md", [
        'approved_checks: {"unit":"pytest -q","AC-0001":"ruff check"}',
        'ac_check_map: {"AC-0001":["unit"],"AC-0002":["AC-0001"]}',
    ])
    prompt = blind.render_blind_pack_for_prompt(pack)
    ids = next(line for line in prompt.splitlines() if line.startswith("approved_check_ids:"))
    assert ids == 'approved_check_ids: ["AC-0002", "unit"]'
    hidden = _prompt_pack(tmp_path, "blind-frozen-label.md", [
        'approved_checks: {"AC-0001":"pytest -q","FZ":"ruff check"}',
        'ac_check_map: {"AC-0001":["unit"]}',
    ])
    hidden_prompt = blind.render_blind_pack_for_prompt(hidden)
    hidden_ids = next(
        line for line in hidden_prompt.splitlines() if line.startswith("approved_check_ids:")
    )
    assert hidden_ids == 'approved_check_ids: ["FZ"]'
    assert "Approved check IDs unavailable" not in hidden_prompt


# ── F25: delta pack honors ac_check_map in overhead/budget ──────────────────


def _git(root: Path, *args: str) -> str:
    done = subprocess.run(
        ["git", "-c", "user.name=Test", "-c", "user.email=test@example.com", *args],
        cwd=root, check=True, capture_output=True, text=True, encoding="utf-8",
    )
    return done.stdout.strip()


def test_delta_pack_ac_check_map_participates_in_overhead_and_budget(
    tmp_path: Path,
) -> None:
    paths = resolve_paths()
    ensure_dirs(paths)
    root = tmp_path / "repo"
    (root / "src").mkdir(parents=True)
    (root / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    _git(root, "init")
    _git(root, "add", "--force", ".")
    _git(root, "commit", "-m", "base")
    base = _git(root, "rev-parse", "HEAD")
    run_id = "r-binding-delta-budget"
    ledger = Ledger(paths.db_path)
    ledger.ensure_run(run_id, str(root), base_commit=base)
    branch = _git(root, "rev-parse", "--abbrev-ref", "HEAD")
    ledger.set_run_integration_info(run_id, branch=branch, worktree=str(root))
    brief = TaskBrief(
        goal="delta budget",
        access=AccessMode.WRITE,
        write_scope=["src/**"],
        acceptance_criteria=[AcceptanceCriterion(id="AC-1", text="fixed", check="pytest -q")],
    )
    row, _ = ledger.prepare_task(
        run_id=run_id, request_id="delta-budget-ac", project_root=str(root), brief=brief,
        agent_id="codex", family="openai", model=None, effort=None,
    )
    import sqlite3
    from contextlib import closing

    with closing(sqlite3.connect(ledger.db_path)) as conn, conn:
        conn.execute("UPDATE tasks SET integrated=1,state='accepted' WHERE task_id=?", (row["task_id"],))
    (root / "src" / "app.py").write_text("VALUE = 2\n" * 4_000, encoding="utf-8")
    _git(root, "commit", "-am", "huge change")
    pack = blind.build_git_delta_review_pack_bundle(
        ledger, run_id, root, f"git:{base}", paths=paths, max_chars=4_000
    )
    content = pack.pack_path.read_text(encoding="utf-8")
    assert "ac_check_map:" in content
    assert pack.truncated is True
    assert len(content.encode("utf-8")) <= 4_000
    manifest = json.loads(
        (pack.manifest_path or pack.pack_path.with_suffix(".manifest.json")).read_text(
            encoding="utf-8"
        )
    )
    assert manifest["ac_check_map"] == {"AC-0001": ["AC-1"]}


def test_empty_delta_rejects_placeholder_overshoot(tmp_path: Path) -> None:
    import sqlite3
    from contextlib import closing

    paths = resolve_paths()
    ensure_dirs(paths)
    root = tmp_path / "repo-empty"
    (root / "src").mkdir(parents=True)
    (root / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    _git(root, "init")
    _git(root, "add", "--force", ".")
    _git(root, "commit", "-m", "base")
    base = _git(root, "rev-parse", "HEAD")
    run_id = "r-binding-delta-empty-budget"
    ledger = Ledger(paths.db_path)
    ledger.ensure_run(run_id, str(root), base_commit=base)
    branch = _git(root, "rev-parse", "--abbrev-ref", "HEAD")
    ledger.set_run_integration_info(run_id, branch=branch, worktree=str(root))
    brief = TaskBrief(
        goal="empty delta budget",
        access=AccessMode.WRITE,
        write_scope=["src/**"],
        acceptance_criteria=[AcceptanceCriterion(id="AC-1", text="fixed", check="pytest -q")],
    )
    row, _ = ledger.prepare_task(
        run_id=run_id, request_id="delta-empty-budget", project_root=str(root), brief=brief,
        agent_id="codex", family="openai", model=None, effort=None,
    )
    with closing(sqlite3.connect(ledger.db_path)) as conn, conn:
        conn.execute("UPDATE tasks SET integrated=1,state='accepted' WHERE task_id=?", (row["task_id"],))
    content = blind.build_git_delta_review_pack(
        ledger, run_id, root, f"git:{base}", paths=paths, max_chars=1_000_000,
    )
    assert content.count("(empty delta)") == 1
    overhead = len(content) - len("(empty delta)")
    with pytest.raises(ValueError, match="delta review pack overhead exceeds max_chars budget"):
        blind.build_git_delta_review_pack(
            ledger, run_id, root, f"git:{base}", paths=paths, max_chars=overhead + 5,
        )
    fitted = blind.build_git_delta_review_pack(
        ledger, run_id, root, f"git:{base}", paths=paths, max_chars=overhead + len("(empty delta)"),
    )
    assert len(fitted) <= overhead + len("(empty delta)")
