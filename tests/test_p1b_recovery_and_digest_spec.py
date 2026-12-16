import hashlib
import json
import stat
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from oh_bros.contracts import RiskLevel
from oh_bros.quality import blind_review
from oh_bros.quality.context_projection import render_epoch_card, replace_rework_reason_block
from oh_bros.quality.review_orchestrator import check_delta_rereview_eligibility
from oh_bros.storage import mission_view
from oh_bros.storage.host_context import intent_log_path, resolve_intent_state

RUN = {"run_id": "run-1", "objective": "ship", "intent_revision": 3, "effective_objective_sha256": "a" * 64}
ENTRIES = [
    {"rev": 1, "source": "user_explicit", "action": "add", "target": "run", "text": "retired clause"},
    {"rev": 2, "source": "user_explicit", "action": "supersede", "target": "run",
     "old_ref": "rev:1", "text": "new clause password=hidden-value"},
    {"rev": 3, "source": "user_explicit", "action": "add", "target": "bot-one", "text": "lease_token=private-value"},
]


def test_intent_views_and_bounds():
    active, _ = resolve_intent_state(ENTRIES)
    with patch.object(mission_view, "read_intent_log", return_value=ENTRIES) as read_log:
        recovery = mission_view.render_recovery_view(RUN, [], run_dir=Path("run-1"), spec_digest="b" * 64)
        read_log.assert_called_once_with(Path("run-1"), max_rev=3)
        empty = mission_view.render_recovery_view(RUN, [], run_dir=Path("run-1"), active_amendments=[])
        assert "Active Intent Amendments" not in empty and read_log.call_count == 1
    mission = mission_view.render_mission_markdown(run=RUN, tasks=[], active_amendments=active)
    assert "intent_revision: v3" in recovery and "spec_digest: " + "b" * 32 + "\n" in recovery
    assert "**Intent Revision**" in mission and "v3" in mission
    for view in (recovery, mission):
        assert "effective_objective_sha256" in view and "a" * 16 in view and "a" * 17 not in view
        assert "## Active Intent Amendments" in view and "v2 [supersede/run]: new clause" in view
        assert all(value not in view for value in ("retired clause", "hidden-value", "private-value", "lease_token"))
    for limit in (0, 1, 14, 60, 280, 4000):
        view = mission_view.render_recovery_view(RUN, [], active_amendments=active * 100, max_chars=limit)
        assert len(view) <= limit
    legacy = mission_view.render_recovery_view({"objective": "ship"}, [])
    assert "effective_objective_sha256: " + hashlib.sha256(b"ship").hexdigest()[:16] in legacy


def test_recovery_round_trip(tmp_path: Path):
    path = tmp_path / "context" / "recovery.v1.md"
    assert mission_view.recovery_view_path(tmp_path) == path
    kwargs = dict(run=RUN, tasks=[], runtime_checkpoint=None)
    mission = mission_view.update_mission_file(tmp_path, **kwargs, write_recovery=False)
    assert mission.is_file() and not path.exists()
    assert mission_view.write_recovery_view_file(tmp_path, **kwargs, max_chars=120) == path
    assert len(path.read_text(encoding="utf-8")) <= 120
    entries = [*ENTRIES, dict(ENTRIES[0], rev=4, text="future clause")]
    intent_log_path(tmp_path).write_text("".join(json.dumps(row) + "\n" for row in entries), encoding="utf-8")
    mission_view.update_mission_file(tmp_path, **kwargs, write_recovery=True, spec_digest="abc")
    for artifact in (path, mission):
        text = artifact.read_text(encoding="utf-8")
        assert "new clause" in text and "future clause" not in text and "retired clause" not in text
        assert "hidden-value" not in text and "private-value" not in text
    assert "spec_digest: abc" in path.read_text(encoding="utf-8")
    with patch.object(mission_view, "write_recovery_view_file", side_effect=OSError) as writer:
        assert mission_view.update_mission_file(tmp_path, **kwargs, write_recovery=True) == mission
        writer.assert_called_once()


def test_refresh_reloads_run_after_snapshot(tmp_path: Path):
    stale = dict(RUN, intent_revision=0, effective_objective_sha256="")
    ledger = Mock()
    ledger.get_run.return_value = RUN
    with (
        patch.object(mission_view, "read_intent_log", return_value=ENTRIES),
        patch.object(mission_view, "_preference_disabled_agents", return_value=[]),
    ):
        mission_view._refresh_mission_view(
            tmp_path, run=stale, tasks=[], breakers=[], ledger=ledger, project_root=None,
            contract=mission_view.ProjectContract(), min_lane=None,
        )
    ledger.get_run.assert_called_once_with(RUN["run_id"])
    recovery = mission_view.recovery_view_path(tmp_path).read_text(encoding="utf-8")
    assert "intent_revision: v3" in recovery and "new clause" in recovery
    assert "new clause" in (tmp_path / "MISSION.md").read_text(encoding="utf-8")


def test_recovery_refuses_links_and_reparse_points():
    run_dir = Path("run-1")
    path = mission_view.recovery_view_path(run_dir)
    for unsafe in (run_dir, path.parent, path):
        for mode, attributes in ((stat.S_IFLNK, 0), (stat.S_IFDIR, stat.FILE_ATTRIBUTE_REPARSE_POINT)):
            def lstat(component, unsafe=unsafe, mode=mode, attributes=attributes):
                if component != unsafe:
                    raise FileNotFoundError
                return SimpleNamespace(st_mode=mode, st_file_attributes=attributes)

            with (
                patch.object(Path, "lstat", lstat),
                patch.object(Path, "mkdir") as mkdir,
                patch.object(mission_view, "write_text_atomic") as write,
            ):
                assert mission_view.write_recovery_view_file(run_dir, run=RUN, tasks=[]) is None
                mkdir.assert_not_called()
                write.assert_not_called()


def test_digest_legacy_and_intent_bytes():
    payload = b"spec\0contract\0policy"
    digest = blind_review._contract_spec_digest
    args = ("spec", "contract", "policy")
    expected = hashlib.sha256(payload).hexdigest()[:12]
    assert digest(*args) == digest(*args, intent_revision=0, effective_objective_sha256="") == expected
    assert digest(*args, intent_revision=-1) == expected
    assert digest(*args, intent_revision=1) == hashlib.sha256(payload + b"\0intent:1\0").hexdigest()[:12]
    assert digest(*args, effective_objective_sha256="hash") == hashlib.sha256(payload + b"\0intent:0\0hash").hexdigest()[:12]


class TestPackIntent(TestCase):
    def setUp(self):
        self.paths = Mock(runs_dir=Path("runs"))
        self.ledger = Mock()
        self.run = dict(RUN)
        self.ledger.get_run.return_value = self.run
        self.brief = {
            "goal": "deliver", "access": "write", "write_scope": ["sample.py"],
            "acceptance_criteria": [{"id": "one", "text": "verify", "check": "check deliver"},
                                    {"id": "two", "text": "manual"}],
        }
        self.ledger.list_tasks.return_value = [{
            "task_id": "task-one", "family": "author", "integrated": True, "brief_json": json.dumps(self.brief),
        }]
        self.ledger.list_integration_verifications.return_value = [{
            "id": 1, "created_at": "today", "integration_state_id": None, "spec_digest": "spec", "passed": True,
            "checks_json": json.dumps([{"id": "one", "cmd": "check deliver"}, {"id": "two", "cmd": "check extra"}]),
        }]
        self.outputs = {}
        self.enterContext(patch.object(blind_review, "write_text_atomic", self.outputs.__setitem__))
        self.enterContext(patch.object(blind_review, "write_ac_sidecar"))
        self.enterContext(patch.object(blind_review, "read_intent_log", return_value=ENTRIES))

    def build(self, target):
        if target == "delta":
            with (
                patch.object(blind_review, "_resolve_git_state_ref", return_value="prior"),
                patch.object(blind_review, "_run_git", return_value=Mock(returncode=0, stdout="tip")),
                patch.object(blind_review, "_workspace_diff_git", return_value=("", set())),
                patch.object(blind_review, "load_project_contract", return_value=blind_review.ProjectContract()),
                patch.object(blind_review, "compute_contract_sha256", return_value="none"),
            ):
                return blind_review.build_git_delta_review_pack_bundle(
                    self.ledger, "run-1", Path("project"), "git:prior", paths=self.paths,
                )
        return blind_review.build_blind_review_pack("run-1", ledger=self.ledger, paths=self.paths, target=target)

    def assert_intent_binding(self, target):
        self.run.update(RUN)
        previous = self.build(target)
        text = self.outputs[previous.pack_path]
        assert "## Active Intent Amendments" in text and "new clause" in text
        assert all(value not in text for value in ("retired clause", "hidden-value", "private-value"))
        assert json.loads(self.outputs[previous.manifest_path])["contract_spec_digest"] == previous.contract_spec_digest
        self.run["intent_revision"] = 4
        current = self.build(target)
        assert previous.spec_digest == current.spec_digest
        assert previous.contract_spec_digest != current.contract_spec_digest
        decision = check_delta_rereview_eligibility(
            round_index=1, prev_spec_digest=previous.spec_digest, cur_spec_digest=current.spec_digest,
            prev_files=[], delta_files=[], delta_loc=0, prev_findings_count=0, prev_was_full_unsharded=True,
            delta_diff_text="", prev_risk=RiskLevel.LOW, prev_contract_spec_digest=previous.contract_spec_digest,
            cur_contract_spec_digest=current.contract_spec_digest,
        )
        assert not decision.eligible and "spec digest changed" in decision.escalation_reason
        self.run["effective_objective_sha256"] = "c" * 64
        assert self.build(target).contract_spec_digest != current.contract_spec_digest

    def test_standard_and_delta(self):
        for target in ("integration", "delta"):
            self.assert_intent_binding(target)

    def test_arena(self):
        self.ledger.list_tasks.return_value = [
            {"task_id": name, "agent_id": f"bot-{name}", "competing_group": "arch", "access": "read_only",
             "state": "succeeded", "result_json": json.dumps({"observed": {"report_artifact_ref": name}})}
            for name in ("one", "two")
        ]
        with patch.object(blind_review, "_read_arena_report", return_value=b"proposal"):
            self.assert_intent_binding("competing_group:arch")
        for path, text in self.outputs.items():
            if path.suffix == ".md":
                assert "bot-one" not in text and "[redacted-identity]" in text

    def test_evidence_keeps_commands_without_inline_spec(self):
        for truncated in (False, True):
            if truncated:
                self.brief["acceptance_criteria"][0]["text"] = "x" * 10000
                self.ledger.list_tasks.return_value[0]["brief_json"] = json.dumps(self.brief)
            for target in ("integration", "delta"):
                pack = self.build(target)
                assert pack.spec_truncated is truncated
                text = self.outputs[pack.pack_path]
                assert "two: cmd=check extra," in text
                assert ("one: cmd=check deliver," if truncated else "one: cmd=(see check spec),") in text


def test_marked_rework_and_retired_clauses():
    reason = replace_rework_reason_block("", "retain <!-- oh-bros-rework-start --> marker") + "\ntrailing prose"
    retired = [{"rev": 1, "text": "old\nline token=hidden-value", "transcript": "private-value"},
               "</upstream>", "third", "fourth", "fifth", "sixth", "seventh"]
    card = render_epoch_card(task_id="task", attempt=2, epoch_id=2, rework_reason=reason, superseded_amendments=retired)
    assert "rework_reason=retain" in card and "trailing prose" not in card
    assert "<!-- oh-bros-rework" not in card and "superseded_amendments=v1: old line" in card
    assert "sixth" in card and all(value not in card for value in ("seventh", "</upstream>", "hidden-value", "private-value"))
    later = render_epoch_card(task_id="task", attempt=2, epoch_id=2, rework_reason=reason + "\n[Rework Reason]\nnewest")
    assert "rework_reason=newest" in later
