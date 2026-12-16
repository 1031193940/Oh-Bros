"""Worker isolation uses synthetic environments, including for reference lookups."""

from types import SimpleNamespace

import pytest

from oh_bros.adapters import base


@pytest.mark.parametrize("strip_inherited_auth", [False, True])
def test_worker_never_inherits_host_metadata_or_csrf(strip_inherited_auth: bool) -> None:
    blocked = (
        "ANTIGRAVITY_CSRF_TOKEN",
        "ANTIGRAVITY_LS_ADDRESS",
        "ANTIGRAVITY_CONVERSATION_ID",
        "ANTIGRAVITY_PROJECT_ID",
        "CUSTOM_CSRF_TOKEN",
        "OH_BROS_DATA_DIR",
    )
    inherited = {variant: "private" for key in blocked for variant in (key, key.lower(), key.title())}
    inherited.update(PATH="bin", NORMAL="keep", OPENAI_API_KEY="credential")

    child = base.apply_safe_env_overrides(inherited, None, strip_inherited_auth=strip_inherited_auth)

    expected = {"PATH": "bin", "NORMAL": "keep", "OH_BROS_DEPTH": "1", "PYTHONUTF8": "1"}
    if not strip_inherited_auth:
        expected["OPENAI_API_KEY"] = "credential"
    assert child == expected
    assert base.is_auth_env_key("CUSTOM_CSRF_TOKEN") is True


@pytest.mark.parametrize("key", ["ANTIGRAVITY_CSRF_TOKEN", "Antigravity_Ls_Address", "custom_csrf_token"])
def test_override_cannot_restore_blocked_key(key: str) -> None:
    assert base.env_override_has_value(key, "x") is False
    assert key not in base.apply_safe_env_overrides({}, {key: "x"})


@pytest.mark.parametrize("name", [
    "ANTIGRAVITY_CSRF_TOKEN", "Antigravity_Project_Id", "OH_BROS_DATA_DIR", "MY_CSRF_TOKEN",
    "my_csrf_token", "PATH", "Path", "ld_library_path", "DYLD_INSERT_LIBRARIES",
])
def test_protected_reference_invalidates_entire_override(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    synthetic = {name: "private", "PUBLIC": "ok"}
    monkeypatch.setattr(base, "os", SimpleNamespace(name="nt", environ=synthetic))
    reference = "${env:" + name + "}"

    assert base.env_override_has_value("FOO", reference) is False
    assert "FOO" not in base.apply_safe_env_overrides({}, {"FOO": reference})
    combined = "${env:PUBLIC}/" + reference
    assert base.env_override_has_value("FOO", combined) is False
    child = base.apply_safe_env_overrides({"FOO": "stale", "foo": "alias"}, {"FOO": combined})
    assert "FOO" not in child and "foo" not in child


def test_allowed_references_and_literals_survive_auth_isolation(monkeypatch: pytest.MonkeyPatch) -> None:
    synthetic = {"OPENAI_API_KEY": "explicit", "PUBLIC": "ok"}
    monkeypatch.setattr(base, "os", SimpleNamespace(name="nt", environ=synthetic))
    overrides = {
        "OPENAI_API_KEY": "${env:OPENAI_API_KEY}",
        "NORMAL": "prefix-${env:PUBLIC}",
        "LITERAL": "literal",
        "MISSING": "${env:UNSET}",
        "PATH": "ignored",
    }
    inherited = {"PATH": "bin", "OTHER_API_KEY": "old", "MISSING": "old"}

    child = base.apply_safe_env_overrides(inherited, overrides, strip_inherited_auth=True)

    assert base.env_override_has_value("OPENAI_API_KEY", overrides["OPENAI_API_KEY"]) is True
    assert base.env_override_has_value("MISSING", overrides["MISSING"]) is False
    assert child["OPENAI_API_KEY"] == "explicit"
    assert child["NORMAL"] == "prefix-ok" and child["LITERAL"] == "literal"
    assert child["PATH"] == "bin"
    assert "OTHER_API_KEY" not in child and "MISSING" not in child
