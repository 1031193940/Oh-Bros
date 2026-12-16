from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any
from unittest import TestCase
from unittest.mock import patch

from oh_bros import hooks_cmd
from oh_bros.paths import OhBrosPaths
from oh_bros.storage import host_context
from oh_bros.storage.mission_view import render_session_relay_template


class TestSessionRelay(TestCase):
    def test_first_message(self) -> None:
        message = render_session_relay_template("run-a", project_root="project")
        self.assertEqual(message.splitlines()[:4], [
            "/bros-orchestrate", "run_id: run-a", "project_root: project", "intent_revision: v0",
        ])
        self.assertIn("oh_bros_status(run_id='run-a', view='recovery')", message)
        self.assertIn("run_leases", message)
        self.assertNotIn("recovery_ref", message)
        self.assertEqual(message, render_session_relay_template("run-a", project_root="project"))

    def test_native_warning_precedes_explicit_command(self) -> None:
        message = render_session_relay_template(
            "run-a", project_root="project", intent_revision=4, command="/bros-review",
            recovery_ref="context/recovery.v1.md", active_native_tasks=2,
        )
        warning, command, *_ = message.splitlines()
        self.assertTrue(warning.startswith("WARNING: 2 active native:*"))
        self.assertIn("wait", warning.lower())
        self.assertIn("cancel", warning)
        self.assertEqual(command, "/bros-review")
        self.assertIn("intent_revision: v4", message)
        self.assertIn("recovery_ref: context/recovery.v1.md", message)

    def test_untrusted_fields_stay_inline(self) -> None:
        message = render_session_relay_template(
            "run\r\none\x00token=hidden1", project_root="project\tname\u2028password=hidden2",
            command="/bros-sk-hidden3", recovery_ref="a\x1b\nb\x85secret=hidden4",
        )
        self.assertNotIn("hidden", message)
        self.assertIn("REDACTED", message)
        self.assertEqual(len(message.splitlines()), 7)
        self.assertTrue(all(char == "\n" or char.isprintable() for char in message))

    def test_invalid_arguments(self) -> None:
        invalid: dict[str, list[Any]] = {
            "run_id": ["", "  ", None, 1, "\x00"],
            "project_root": ["", "\t", None, 42, "\x7f"],
            "command": [None, 1, "", "bros-review", "/other", "/bros-review now", "/bros-a\nb", "/bros-a\x00b"],
            "intent_revision": [True, -1, 1.5, "1"],
            "active_native_tasks": [False, -1, 0.5, "0"],
        }
        for field, values in invalid.items():
            for value in values:
                arguments = {"run_id": "run-a", "project_root": "project", field: value}
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    render_session_relay_template(**arguments)


def _paths(root: Path) -> OhBrosPaths:
    return OhBrosPaths(
        data_dir=root, config_dir=root, cache_dir=root, db_path=root / "ledger.db", runs_dir=root / "runs",
        default_worktree_root=root / "worktrees", global_plugin_dir=root / "plugins",
    )


_ACQUIRED = "2025-01-01T00:00:00Z"
_FUTURE = "2099-01-01T00:00:00Z"


def _create_leases(paths: OhBrosPaths, *rows: tuple[str, str, str, str, str]) -> None:
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute("CREATE TABLE run_leases (run_id TEXT PRIMARY KEY, owner_id, holder_kind, acquired_at, expires_at)")
        conn.executemany("INSERT INTO run_leases VALUES (?, ?, ?, ?, ?)", rows)


def _check(
    paths: OhBrosPaths, state: dict[str, Any], run_ids: tuple[str, ...] = ("run-a",), conversation: str = "local",
) -> tuple[list[dict[str, Any]], bool]:
    return hooks_cmd._check_run_lease_conflict_steps(
        paths, conversation_id=conversation, bound_run_ids=run_ids, state=state,
    )


def test_missing_and_unmigrated_ledger_are_untouched(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    state: dict[str, Any] = {}
    assert _check(paths, state) == ([], False)
    assert not paths.db_path.exists()
    with closing(sqlite3.connect(paths.db_path)) as conn:
        conn.execute("CREATE TABLE runs (run_id TEXT)")
    before = paths.db_path.read_bytes()
    assert _check(paths, state) == ([], False)
    assert paths.db_path.read_bytes() == before
    assert state == {}


def test_no_conflict_or_invalid_expiry(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _create_leases(
        paths,
        ("own", " local ", "host", _ACQUIRED, _FUTURE),
        ("old", "remote", "host", _ACQUIRED, "2000-01-01T00:00:00Z"),
        ("bad", "remote", "host", _ACQUIRED, "bad-date"),
        ("overflow", "remote", "host", _ACQUIRED, "9999-12-31T23:59:59-01:00"),
        ("unbound", "remote", "host", _ACQUIRED, _FUTURE),
    )
    state: dict[str, Any] = {}
    assert _check(paths, state, ("missing", "own", "old", "bad", "overflow"), " local ") == ([], False)
    with patch.object(hooks_cmd, "_connect_readonly") as connect:
        assert _check(paths, state, ()) == ([], False)
        assert _check(paths, state, ("unbound",), " ") == ([], False)
        connect.assert_not_called()
    assert state == {}


def test_warning_is_per_acquisition_and_read_only(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _create_leases(paths, ("run-a", "remote", "runtime", _ACQUIRED, _FUTURE))
    state: dict[str, Any] = {}
    before = paths.db_path.read_bytes()
    steps, changed = _check(paths, state)
    assert changed and len(steps) == 1
    message = steps[0]["systemMessage"]["systemMessage"]
    for part in (
        "[Run Lease Conflict]", "run_id=run-a", "owner_id=remote", "holder_kind=runtime", f"expires_at={_FUTURE}",
        "overlapping writes", "force=True", "takeover_reason",
    ):
        assert part in message
    assert state["lease_conflict_keys"] == [f"run-a|remote|{_ACQUIRED}"]
    assert _check(paths, state) == ([], False)
    assert paths.db_path.read_bytes() == before
    assert host_context.get_host_projection_bytes(paths, "run-a")["hook_inject"] == len(message.encode("utf-8"))
    assert not list(host_context.host_context_dir(paths).glob("conv-*.json"))

    with closing(sqlite3.connect(paths.db_path)) as conn:
        with conn:
            conn.execute("UPDATE run_leases SET expires_at = '2099-02-01T00:00:00+00:00'")
        assert _check(paths, state) == ([], False)
        with conn:
            conn.execute("UPDATE run_leases SET acquired_at = '2025-02-01T00:00:00Z'")
        steps, changed = _check(paths, state)
        assert changed and len(steps) == 1
        assert "2099-02-01T00:00:00+00:00" in steps[0]["systemMessage"]["systemMessage"]
        assert _check(paths, state) == ([], False)


def test_warnings_preserve_binding_order_and_cap_history(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    run_ids = tuple(f"run-{number:02}" for number in reversed(range(35)))
    _create_leases(paths, *((run_id, "remote", "cli", _ACQUIRED, "2099-01-01T00:00:00") for run_id in run_ids))
    state: dict[str, Any] = {}
    steps, changed = _check(paths, state, run_ids)
    assert changed and len(steps) == len(run_ids)
    for run_id, step in zip(run_ids, steps):
        assert run_id in step["systemMessage"]["systemMessage"]
    assert state["lease_conflict_keys"] == [f"{run_id}|remote|{_ACQUIRED}" for run_id in run_ids[-32:]]
    assert _check(paths, state, run_ids[-32:]) == ([], False)


def test_warning_stays_compact_and_survives_accounting_error(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    run_id = "r" * 128
    owner = "远端\n\x00token=hidden " + "a" * 500
    _create_leases(paths, (run_id, owner, "runtime", _ACQUIRED, "2099-01-01T00:00:00.123456+00:00"))
    with patch.object(host_context, "record_host_projection_bytes", side_effect=OSError) as record:
        steps, changed = _check(paths, {}, (run_id,))
    assert changed and len(steps) == 1
    message = steps[0]["systemMessage"]["systemMessage"]
    assert message.isprintable() and len(message) <= 400
    assert "hidden" not in message and "REDACTED" in message
    assert "force=True" in message and "takeover_reason" in message
    record.assert_called_once_with(paths, run_id, channel="hook_inject", byte_count=len(message.encode("utf-8")))


def test_pre_invocation_persists_only_host_warnings(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _create_leases(paths, ("run-a", "remote", "host", _ACQUIRED, _FUTURE))
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute("CREATE TABLE runs (run_id, status, applied_state, norm_project_root, project_root, updated_at)")
        conn.execute("INSERT INTO runs VALUES ('run-a', 'active', 'pending', NULL, ?, 0)", (str(tmp_path),))

    def invoke(conversation: str, number: int, suffix: str = "") -> list[str]:
        response = hooks_cmd.handle_pre_invocation({
            "conversationId": conversation, "workspaceRoot": str(tmp_path),
            "invocationNum": number, "prompt": "/bros-orchestrate" + suffix,
        })
        return [step["systemMessage"]["systemMessage"] for step in response.get("injectSteps", [])]

    with (
        patch.object(hooks_cmd, "resolve_paths", return_value=paths),
        patch.object(hooks_cmd, "_is_worker_hook", return_value=False),
        patch.object(hooks_cmd, "_is_trusted_subagent", return_value=False),
        patch.object(hooks_cmd, "_root_supports_dirty_scan", return_value=False),
    ):
        assert invoke("child", 1, " [oh-bros task=t-1234567890]") == []
        messages = invoke("local", 1)
        assert len(messages) == 1 and "[Run Lease Conflict]" in messages[0]
        assert invoke("local", 2) == []
        with closing(sqlite3.connect(paths.db_path)) as conn, conn:
            conn.execute("UPDATE run_leases SET owner_id = 'other', acquired_at = '2025-03-01T00:00:00Z'")
        messages = invoke("local", 3)
        assert len(messages) == 1 and "owner_id=other" in messages[0]
        assert invoke("local", 4) == []
    assert not list(host_context.host_context_dir(paths).glob("conv-*.json"))
