"""Wave 1 slice M3 identity/schema tests for replay paths and review-pack metadata parsers."""

from __future__ import annotations

import json
from typing import Any

import pytest
from pydantic import ValidationError

from oh_bros.contracts import (
    AcceptanceCriterion,
    FrozenCheckSpec,
    PathGateSpec,
    TaskBrief,
    TaskRole,
    VerificationConfig,
    validate_replay_paths,
)
from oh_bros.quality.review_pack_meta import (
    ParsedField,
    blinded_criteria,
    blinded_criteria_with_source,
    is_safe_criterion_id,
    pack_ac_catalog_flag,
    parse_ac_catalog_state,
    parse_ac_check_map_state,
    parse_approved_check_specs_state,
    parse_approved_checks_state,
    review_declarative_criteria,
)


def test_validate_replay_paths_normalizes_and_dedups() -> None:
    assert validate_replay_paths(
        [
            "src/**/*.py",
            "frontend/",
            "pyproject.toml",
            "./src//app.py",
            "src\\app.py",
            "frontend//",
            "src/**/*.py",
            "**/*",
        ]
    ) == [
        "src/**/*.py",
        "frontend/",
        "pyproject.toml",
        "src/app.py",
        "**/*",
    ]
    assert validate_replay_paths(["*", "**", "**/*", "././src/app.py", "frontend/"]) == [
        "*",
        "**",
        "**/*",
        "src/app.py",
        "frontend/",
    ]


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "   ",
        "src/\x00a.py",
        "src/\r",
        "src/\n",
        "/abs/path",
        "\\abs\\path",
        "\\\\server\\share",
        "//server/share",
        "C:foo",
        "C:/foo",
        "../x",
        "a/../b",
        ".",
        "./",
        "a\\..\\b",
        "./C:/x",
    ],
)
def test_validate_replay_paths_rejects_invalid_entries(bad: str) -> None:
    with pytest.raises(ValueError):
        validate_replay_paths([bad])


def test_validate_replay_paths_strips_whitespace_before_slash_checks() -> None:
    assert validate_replay_paths([" src/** ", " ./src//app.py ", "\tfrontend/\t", " src\\app.py "]) == [
        "src/**",
        "src/app.py",
        "frontend/",
    ]
    for bad in (" /etc", " .", " ./", " ./ ", " \\abs", " c:/foo", " src/../x ", " src/app.py\n "):
        with pytest.raises(ValueError):
            validate_replay_paths([bad])


def test_validate_replay_paths_rejects_non_list_and_non_str() -> None:
    for bad in ("src/app.py", None, ("src/app.py",)):
        with pytest.raises(ValueError):
            validate_replay_paths(bad)  # type: ignore[arg-type]
    for bad_item in (1, None, ["nested"]):
        with pytest.raises(ValueError):
            validate_replay_paths(["src/app.py", bad_item])  # type: ignore[list-item]


def test_replay_paths_defaults_and_validation_on_contract_models() -> None:
    assert FrozenCheckSpec(id="unit", cmd="pytest").replay_paths == []
    assert PathGateSpec(id="gate", cmd="ruff check", paths=["src/**"]).replay_paths == []
    assert VerificationConfig().replay_paths == []

    frozen = FrozenCheckSpec(id="unit", cmd="pytest", replay_paths=["./src\\app.py", "src//app.py"])
    assert frozen.replay_paths == ["src/app.py"]
    gate = PathGateSpec(id="gate", cmd="ruff check", replay_paths=["frontend/"])
    assert gate.replay_paths == ["frontend/"]
    config = VerificationConfig(
        frozen_checks=[{"id": "unit", "cmd": "pytest", "replay_paths": ["src/**"]}],
        path_gates=[{"id": "gate", "paths": ["src/**"], "cmd": "ruff check", "replay_paths": ["src/"]}],
        replay_paths=["tests/**"],
    )
    assert config.replay_paths == ["tests/**"]
    assert config.frozen_checks[0].replay_paths == ["src/**"]
    assert config.path_gates[0].replay_paths == ["src/"]

    models: list[tuple[type[Any], dict[str, Any]]] = [
        (FrozenCheckSpec, {"id": "unit", "cmd": "pytest"}),
        (PathGateSpec, {"id": "gate", "cmd": "ruff check"}),
        (VerificationConfig, {}),
    ]
    for model, kwargs in models:
        for bad in (["../escape"], ["/abs"], ["C:/x"], ["a\x00b"], "src/app.py"):
            with pytest.raises(ValidationError):
                model(**kwargs, replay_paths=bad)


def test_parse_approved_check_specs_state_absent_valid_and_in_memory() -> None:
    assert parse_approved_check_specs_state({}) == ParsedField("absent")
    empty = parse_approved_check_specs_state({"approved_check_specs": "{}"})
    assert empty == ParsedField("valid", {})

    raw = {
        "unit": {
            "cmd": " pytest -q ",
            "mode": "must_pass",
            "kind": "behavioral",
            "replay_paths": ["./src//a.py", "tests/**"],
        },
        "gate": {"cmd": "ruff check", "mode": None, "kind": "", "replay_paths": ["src/"]},
        "plain": {"cmd": "echo ok"},
    }
    expected = {
        "unit": {
            "cmd": "pytest -q",
            "mode": "must_pass",
            "kind": "behavioral",
            "replay_paths": ["src/a.py", "tests/**"],
        },
        "gate": {"cmd": "ruff check", "mode": "", "kind": "", "replay_paths": ["src/"]},
        "plain": {"cmd": "echo ok", "mode": "", "kind": ""},
    }
    via_json = parse_approved_check_specs_state({"approved_check_specs": json.dumps(raw)})
    assert via_json == ParsedField("valid", expected)
    via_mapping = parse_approved_check_specs_state({"approved_check_specs": raw})
    assert via_mapping == ParsedField("valid", expected)


@pytest.mark.parametrize(
    "meta",
    [
        {"approved_check_specs": "{not json"},
        {"approved_check_specs": "[]"},
        {"approved_check_specs": "null"},
        {"approved_check_specs": 123},
        {"approved_check_specs_truncated": "true"},
        {"approved_check_specs_truncated": "true", "approved_check_specs": "{}"},
        {"approved_check_specs": '{"unit": {"cmd": "a"}, "unit": {"cmd": "b"}}'},
        {"approved_check_specs": '{"unit": {"cmd": "a"}, " unit ": {"cmd": "b"}}'},
        {"approved_check_specs": json.dumps({" ": {"cmd": "a"}})},
        {"approved_check_specs": json.dumps({"unit": "pytest"})},
        {"approved_check_specs": json.dumps({"unit": {}})},
        {"approved_check_specs": json.dumps({"unit": {"cmd": ""}})},
        {"approved_check_specs": json.dumps({"unit": {"cmd": "   "}})},
        {"approved_check_specs": json.dumps({"unit": {"cmd": 1}})},
        {"approved_check_specs": json.dumps({"unit": {"cmd": "a", "mode": "bogus"}})},
        {"approved_check_specs": json.dumps({"unit": {"cmd": "a", "mode": 1}})},
        {"approved_check_specs": json.dumps({"unit": {"cmd": "a", "kind": "vacuous"}})},
        {"approved_check_specs": json.dumps({"unit": {"cmd": "a", "kind": 1}})},
        {"approved_check_specs": json.dumps({"unit": {"cmd": "a", "replay_paths": []}})},
        {"approved_check_specs": json.dumps({"unit": {"cmd": "a", "replay_paths": "src/"}})},
        {"approved_check_specs": json.dumps({"unit": {"cmd": "a", "replay_paths": None}})},
        {"approved_check_specs": json.dumps({"unit": {"cmd": "a", "replay_paths": ["../x"]}})},
        {"approved_check_specs": json.dumps({"unit": {"cmd": "a", "replay_paths": [1]}})},
        {"approved_check_specs": json.dumps({"good": {"cmd": "a"}, "bad": {"cmd": ""}})},
    ],
)
def test_parse_approved_check_specs_state_invalid(meta: dict[str, Any]) -> None:
    assert parse_approved_check_specs_state(meta) == ParsedField("invalid")


@pytest.mark.parametrize(
    "meta",
    [
        {"approved_checks": "{not json"},
        {"approved_checks": "[]"},
        {"approved_checks": 123},
        {"approved_checks_truncated": "true"},
        {"approved_checks_truncated": "true", "approved_checks": "{}"},
        {"approved_checks": '{"a": "x", "a": "y"}'},
        {"approved_checks": '{"a": "x", " a ": "y"}'},
        {"approved_checks": json.dumps({"": "x"})},
        {"approved_checks": json.dumps({"a": ""})},
        {"approved_checks": json.dumps({"a": "   "})},
        {"approved_checks": json.dumps({"a": 1})},
        {"approved_checks": json.dumps({"good": "x", "bad": ""})},
    ],
)
def test_parse_approved_checks_state_invalid(meta: dict[str, Any]) -> None:
    assert parse_approved_checks_state(meta) == ParsedField("invalid")


def test_parse_approved_checks_state_absent_and_valid() -> None:
    assert parse_approved_checks_state({}) == ParsedField("absent")
    assert parse_approved_checks_state({"approved_checks": "{}"}) == ParsedField("valid", {})
    parsed = parse_approved_checks_state(
        {"approved_checks": json.dumps({" gate ": " ruff check ", "unit": "pytest -q"})}
    )
    assert parsed == ParsedField("valid", {"gate": "ruff check", "unit": "pytest -q"})
    assert parse_approved_checks_state({"approved_checks": {"unit": "pytest -q"}}) == ParsedField(
        "valid", {"unit": "pytest -q"}
    )


@pytest.mark.parametrize(
    "meta",
    [
        {"ac_catalog": "{not json"},
        {"ac_catalog": "{}"},
        {"ac_catalog": 123},
        {"ac_catalog_truncated": "true"},
        {"ac_catalog_truncated": "true", "ac_catalog": "[]"},
        {"ac_catalog": json.dumps([{"id": "AC-0002", "bytes": 10}])},
        {"ac_catalog": json.dumps([{"id": "AC-0001", "bytes": True}])},
        {"ac_catalog": json.dumps([{"id": "AC-0001", "bytes": False}])},
        {"ac_catalog": json.dumps([{"id": "AC-0001", "bytes": 0}])},
        {"ac_catalog": json.dumps([{"id": "AC-0001", "bytes": -1}])},
        {"ac_catalog": json.dumps([{"id": "AC-0001", "bytes": 10, "extra": 1}])},
        {"ac_catalog": json.dumps([{"id": "AC-0001"}])},
        {"ac_catalog": json.dumps(["AC-0001"])},
        {"ac_catalog": '{"ac": [{"id": "AC-0001", "bytes": 1, "bytes": 2}]}'},
    ],
)
def test_parse_ac_catalog_state_invalid(meta: dict[str, Any]) -> None:
    assert parse_ac_catalog_state(meta) == ParsedField("invalid")


def test_parse_ac_catalog_state_absent_and_valid() -> None:
    assert parse_ac_catalog_state({}) == ParsedField("absent")
    assert parse_ac_catalog_state({"ac_catalog": "[]"}) == ParsedField("valid", [])
    catalog = [{"id": "AC-0001", "bytes": 10}, {"id": "AC-0002", "bytes": 20}]
    assert parse_ac_catalog_state({"ac_catalog": json.dumps(catalog)}) == ParsedField("valid", catalog)
    assert parse_ac_catalog_state({"ac_catalog": catalog}) == ParsedField("valid", catalog)


@pytest.mark.parametrize(
    "meta",
    [
        {"ac_check_map": "{not json"},
        {"ac_check_map": "[]"},
        {"ac_check_map": 123},
        {"ac_check_map_truncated": "true"},
        {"ac_check_map_truncated": "true", "ac_check_map": "{}"},
        {"ac_check_map": '{"AC-0001": ["a"], "AC-0001": ["b"]}'},
        {"ac_check_map": '{"AC-0001": ["a"], " AC-0001 ": ["b"]}'},
        {"ac_check_map": json.dumps({"gate": ["a"]})},
        {"ac_check_map": json.dumps({"AC-1": ["a"]})},
        {"ac_check_map": json.dumps({"ac-0001": ["a"]})},
        {"ac_check_map": json.dumps({"AC-0001": "a"})},
        {"ac_check_map": json.dumps({"AC-0001": [1]})},
        {"ac_check_map": json.dumps({"AC-0001": [""]})},
        {"ac_check_map": json.dumps({"AC-0001": ["   "]})},
        {"ac_check_map": json.dumps({"AC-0001": ["b", "a"]})},
        {"ac_check_map": json.dumps({"AC-0001": ["a", "a"]})},
    ],
)
def test_parse_ac_check_map_state_invalid(meta: dict[str, Any]) -> None:
    assert parse_ac_check_map_state(meta) == ParsedField("invalid")


def test_parse_ac_check_map_state_absent_valid_and_key_set_validation() -> None:
    assert parse_ac_check_map_state({}) == ParsedField("absent")
    assert parse_ac_check_map_state({"ac_check_map": "{}"}) == ParsedField("valid", {})
    raw = {"AC-0001": ["FZ", "PG"], "AC-0002": []}
    assert parse_ac_check_map_state({"ac_check_map": json.dumps(raw)}) == ParsedField("valid", raw)
    assert parse_ac_check_map_state({"ac_check_map": raw}) == ParsedField("valid", raw)
    assert parse_ac_check_map_state(
        {"ac_check_map": json.dumps(raw)},
        valid_ac_ids={"AC-0001", "AC-0002"},
    ) == ParsedField("valid", raw)

    # Exact key-set equality with `valid_ac_ids`.
    assert parse_ac_check_map_state(
        {"ac_check_map": json.dumps({"AC-0001": ["FZ"]})},
        valid_ac_ids={"AC-0001", "AC-0002"},
    ) == ParsedField("invalid")
    assert parse_ac_check_map_state(
        {"ac_check_map": json.dumps({"AC-0001": ["FZ"], "AC-0002": []})},
        valid_ac_ids={"AC-0001"},
    ) == ParsedField("invalid")


def test_blinded_criteria_with_source_is_byte_identical_and_tracks_all_sources() -> None:
    brief_a = TaskBrief(
        role=TaskRole.VERIFY_REVIEW,
        goal="review",
        review_target="workspace_diff",
        acceptance_criteria=[
            AcceptanceCriterion(id="AC-1", text="First", check="pytest -q", mode="must_pass", kind="behavioral"),
            AcceptanceCriterion(id="AC-2", text="Second", check=None),
        ],
    )
    brief_b = TaskBrief(
        role=TaskRole.IMPLEMENT,
        goal="implement",
        acceptance_criteria=[
            AcceptanceCriterion(id="AC-1", text="First", check="pytest -q", mode="expect_red", kind="static"),
            AcceptanceCriterion(id="AC-1", text="First", check="pytest -q"),
            AcceptanceCriterion(id="AC-2", text="Second", check=None),
            AcceptanceCriterion(id="AC-3", text="Third", check="ruff check"),
        ],
    )
    rows, catalog, sources = blinded_criteria_with_source([("t-a", brief_a), ("t-b", brief_b)])
    base_rows, base_catalog = blinded_criteria([brief_a, brief_b])
    assert rows == base_rows
    assert catalog == base_catalog
    assert [entry["id"] for entry in catalog] == ["AC-0001", "AC-0002", "AC-0003"]
    assert catalog == [
        {"id": blind_id, "bytes": len(row.encode("utf-8"))}
        for blind_id, row in zip([entry["id"] for entry in catalog], rows, strict=True)
    ]
    assert [(task_id, ac.id, ac.mode, ac.kind) for task_id, ac in sources["AC-0001"]] == [
        ("t-a", "AC-1", "must_pass", "behavioral"),
        ("t-b", "AC-1", "expect_red", "static"),
        ("t-b", "AC-1", None, None),
    ]
    assert [(task_id, ac.id) for task_id, ac in sources["AC-0002"]] == [("t-a", "AC-2"), ("t-b", "AC-2")]
    assert [(task_id, ac.id) for task_id, ac in sources["AC-0003"]] == [("t-b", "AC-3")]


def test_pack_ac_catalog_flag_tristate() -> None:
    assert pack_ac_catalog_flag({}) is None
    assert pack_ac_catalog_flag({"ac_catalog": "{bad"}) is None
    assert pack_ac_catalog_flag({"ac_catalog_truncated": "true", "ac_catalog": "[]"}) is None
    assert pack_ac_catalog_flag({"ac_catalog": json.dumps([{"id": "AC-0002", "bytes": 1}])}) is None
    assert pack_ac_catalog_flag({"ac_catalog": "[]"}) is False
    assert pack_ac_catalog_flag({"ac_catalog": json.dumps([{"id": "AC-0001", "bytes": 5}])}) is True


def _declarative_brief(
    *,
    role: TaskRole = TaskRole.VERIFY_REVIEW,
    review_target: str | None = "workspace_diff",
) -> tuple[TaskBrief, list[AcceptanceCriterion]]:
    criteria = [
        AcceptanceCriterion(id="AC-0001", text="Executable", check="pytest -q"),
        AcceptanceCriterion(id="AC-0002", text="Declarative", check=None),
        AcceptanceCriterion(id="AC-0003", text="Whitespace check", check="   "),
        AcceptanceCriterion(id="AC-0002", text="Duplicate declarative", check=""),
        AcceptanceCriterion(id="AC-0001", text="Collides with executable", check=""),
        AcceptanceCriterion(id="python -c 'print(1)'", text="Unsafe argv id", check=None),
        AcceptanceCriterion(id="AC-0004", text="   ", check=None),
        AcceptanceCriterion(id="AC-0005", text="Second declarative", check=None),
    ]
    brief = TaskBrief(role=role, goal="review", review_target=review_target, acceptance_criteria=criteria)
    return brief, criteria


def test_review_declarative_criteria_filters_and_dedups() -> None:
    brief, criteria = _declarative_brief()
    out = review_declarative_criteria(brief, pack_has_ac_catalog=False)
    assert [ac.id for ac in out] == ["AC-0002", "AC-0003", "AC-0005"]
    assert [ac.text for ac in out] == ["Declarative", "Whitespace check", "Second declarative"]
    assert out[0] is criteria[1]
    assert out[1] is criteria[2]
    assert out[2] is criteria[7]


def test_review_declarative_criteria_requires_exact_scope_and_empty_catalog_flag() -> None:
    brief, _ = _declarative_brief()
    assert review_declarative_criteria(brief, pack_has_ac_catalog=True) == []
    assert review_declarative_criteria(brief, pack_has_ac_catalog=None) == []
    implement_brief, _ = _declarative_brief(role=TaskRole.IMPLEMENT)
    assert review_declarative_criteria(implement_brief, pack_has_ac_catalog=False) == []
    integration_brief, _ = _declarative_brief(review_target="integration")
    assert review_declarative_criteria(integration_brief, pack_has_ac_catalog=False) == []
    no_target_brief, _ = _declarative_brief(review_target=None)
    assert review_declarative_criteria(no_target_brief, pack_has_ac_catalog=False) == []
    empty_brief = TaskBrief(role=TaskRole.VERIFY_REVIEW, goal="review", review_target="workspace_diff")
    assert review_declarative_criteria(empty_brief, pack_has_ac_catalog=False) == []


@pytest.mark.parametrize(
    "good",
    ["AC-0001", "DOC/1", "t-0123456789:spec-unit", "AC-1.2", "PG-1", "gate", "FZ_1", "src/app.py:4"],
)
def test_is_safe_criterion_id_accepts(good: str) -> None:
    assert is_safe_criterion_id(good)


@pytest.mark.parametrize(
    "bad",
    [
        "python -c 'print(1)'",
        "../a",
        "/abs",
        "a\\b",
        "a//b",
        "a:",
        ":a",
        "a/",
        "",
        " ",
        "a b",
        "-c",
        ".hidden",
        "a..b",
        "a" * 129,
        123,
    ],
)
def test_is_safe_criterion_id_rejects(bad: Any) -> None:
    assert not is_safe_criterion_id(bad)
