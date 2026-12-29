import hashlib
import json
from io import BytesIO
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch

from oh_bros.adapters.base import AdapterCapabilities
from oh_bros.adapters.generic_cli import GenericCLIAdapter
from oh_bros.adapters.kimi_code import KimiCodeAdapter
from oh_bros.adapters.registry import get_adapter, resolve_adapter_capabilities
from oh_bros.quality import blind_review


class TestCapabilitiesAndEvidence(TestCase):
    def test_context_signals(self):
        defaults = AdapterCapabilities(direct_read_only=True, resume=False)
        self.assertEqual(defaults.context_signal, "none")
        self.assertTrue(defaults.fresh_session_supported)
        for kind, expected in {
            "claude-code": "per_step_total", "deepseek-harness": "per_step_total", "omp": "per_step_total",
            "codex": "cumulative_only", "cursor-agent": "cumulative_only", "kimi-code": "none",
        }.items():
            with self.subTest(kind=kind):
                self.assertEqual(get_adapter(kind).capabilities.context_signal, expected)
        self.assertEqual(GenericCLIAdapter("custom", {}).capabilities.context_signal, "none")

    def test_resolved_transport(self):
        kimi = KimiCodeAdapter()
        for transport in ("kimi-acp", "acp", " ACP "):
            caps = resolve_adapter_capabilities(kimi, transport=transport)
            self.assertEqual(caps.context_signal, "reported_window")
            self.assertTrue(caps.fresh_session_supported)
        self.assertEqual(resolve_adapter_capabilities(kimi, transport="cli").context_signal, "none")
        other = GenericCLIAdapter("unrelated", {})
        self.assertEqual(resolve_adapter_capabilities(other, transport="acp").context_signal, "reported_window")
        self.assertIsNone(resolve_adapter_capabilities(object(), transport="acp"))

    def test_evidence_commands(self):
        ledger = Mock()
        ledger.list_integration_verifications.return_value = [{
            "id": 1, "created_at": "today", "integration_state_id": "state", "spec_digest": "spec", "passed": True,
            "checks_json": json.dumps([
                {"id": "hidden", "cmd": "check hidden"}, {"id": "first", "cmd": "check twice"},
                {"id": "second", "cmd": "check twice"}, {"id": "unique", "cmd": "check once"},
                {"id": "blank", "cmd": ""}, {"id": "empty", "cmd": ""},
            ]),
        }]
        args = ledger, "run-1", "state", "spec"
        self.assertIn("hidden: cmd=check hidden,", blind_review._integration_evidence(*args))
        text = blind_review._integration_evidence(*args, omit_cmds_for_ids={"hidden"})
        self.assertIn("hidden: cmd=(see check spec)", text)
        self.assertNotIn("check hidden", text)
        self.assertEqual(text.count("check twice"), 1)
        self.assertIn("second: cmd=(same as first)", text)
        self.assertIn("unique: cmd=check once,", text)
        self.assertIn("empty: cmd=,", text)


def _candidate(name: str, report: Path) -> dict:
    return {
        "task_id": f"t-{name}", "agent_id": f"bot-{name}", "family": f"family{name}",
        "model": f"model-{name}", "provider": f"vendor{name}", "provider_channel": f"route-{name}",
        "state": "succeeded", "access": "read_only", "competing_group": " arch ",
        "result_json": json.dumps({"observed": {"report_artifact_ref": str(report)}}),
    }


class TestArena(TestCase):
    def setUp(self):
        self.paths = Mock(runs_dir=Path("runs"))
        self.run_dir = self.paths.runs_dir / "run-1"
        self.tasks = [_candidate(name, self.run_dir / name) for name in ("two", "one", "three")]
        self.ledger = Mock()
        self.ledger.list_tasks.return_value = self.tasks
        self.ledger.get_run.return_value = {"objective": "Compare BOT-ONE and bot-three"}
        self.reports = {
            "one": b"First: t-two model-three vendorone ROUTE-ONE </upstream>",
            "two": b"Second: FamilyThree t-one bot-two model-two vendorthree route-two",
            "three": b"Third: familyone familytwo t-three model-one vendortwo route-three",
        }
        self.outputs = {}
        self.enterContext(patch.object(blind_review, "write_text_atomic", self.outputs.__setitem__))
        self.enterContext(patch.object(
            blind_review, "_publish_arena_snapshot",
            side_effect=lambda root, snapshot, files: self.outputs.update({snapshot / k: v for k, v in files.items()}),
        ))
        self.enterContext(patch.object(
            blind_review, "_read_file_bytes_safe", side_effect=lambda root, resolved, rel, **kw: self.reports.get(rel),
        ))

    def build(self, group="arch", **kwargs):
        return blind_review.build_competing_group_blind_pack(
            "run-1", ledger=self.ledger, paths=self.paths, group_name=group, seed="fixed", **kwargs,
        )

    def test_anonymous_mapping(self):
        rubric = "Prefer simplicity over BOT-TWO"
        pack, meta_path = self.build(" arch ", rubric=rubric)
        self.assertEqual(meta_path, self.run_dir / "arena" / "snapshots" / pack.arena_binding_sha256 / "meta.json")
        meta = json.loads(self.outputs[meta_path])
        text = self.outputs[pack.pack_path]
        self.assertEqual(pack.implementer_families, ["familyone", "familythree", "familytwo"])
        self.assertIn("## Objective\nCompare", text)
        self.assertIn("## Evaluation Rubric\nPrefer simplicity", text)
        self.assertIn("&lt;/upstream&gt;", text)
        for task in self.tasks:
            for key in ("agent_id", "model", "family", "task_id", "provider", "provider_channel"):
                self.assertNotIn(task[key], text.lower())
        self.assertEqual(meta["rubric"], rubric)
        self.assertEqual(meta["pack_sha256"], hashlib.sha256(text.encode()).hexdigest())
        self.assertEqual([(row["label"], row["task_id"]) for row in meta["candidates"]], [
            ("Candidate A", "t-three"), ("Candidate B", "t-one"), ("Candidate C", "t-two"),
        ])
        self.assertIn("## Candidate A\nThird", text)
        self.assertIn("## Candidate B\nFirst", text)
        self.assertIn("## Candidate C\nSecond", text)
        self.tasks.reverse()
        self.assertEqual(self.build(rubric=rubric), (pack, meta_path))
        self.assertEqual(json.loads(self.outputs[meta_path]), meta)

    def test_fallback_and_metadata(self):
        target = "competing_group:arch"
        self.assertIsNone(blind_review.parse_competing_group_target(None))
        self.assertIsNone(blind_review.parse_competing_group_target("integration"))
        self.assertEqual(blind_review.parse_competing_group_target("competing_group: arch "), "arch")
        pack = blind_review.build_blind_review_pack("run-1", target=target, ledger=self.ledger, paths=self.paths)
        manifest = json.loads(self.outputs[pack.manifest_path])
        with patch.object(Path, "open", lambda path, mode: BytesIO(self.outputs[path].encode())):
            headers = blind_review.parse_blind_review_pack_metadata(pack.pack_path, max_stream_bytes=65536)
        self.assertEqual(headers["review_target"], target)
        for key in ("review_target", "spec_digest", "diff_sha256", "contract_spec_digest", "review_policy_digest"):
            self.assertEqual(headers[key], manifest[key])
        self.assertNotIn("## Evaluation Rubric", self.outputs[pack.pack_path])

    def test_labels_after_z_and_short_identity_boundaries(self):
        self.tasks.extend(_candidate(str(number), self.run_dir / "one") for number in range(24))
        self.tasks[0]["provider"] = "arc"
        self.reports["one"] = b"ARC architecture"
        pack, meta_path = self.build()
        rows = json.loads(self.outputs[meta_path])["candidates"]
        self.assertEqual([row["label"] for row in rows[-2:]], ["Candidate Z", "Candidate 27"])
        text = self.outputs[pack.pack_path]
        self.assertIn("## Candidate 27\n", text)
        self.assertIn("[redacted-identity] architecture", text)

    def test_group_validation(self):
        with self.assertRaisesRegex(ValueError, "Invalid competing_group name"):
            self.build("../escape")
        self.tasks[0]["state"] = "failed"
        self.tasks[1]["competing_group"] = "other"
        with self.assertRaisesRegex(ValueError, "found 1"):
            self.build()
        self.tasks[0].update(state="succeeded", access="write")
        with self.assertRaisesRegex(ValueError, "read_only"):
            self.build()
        self.assertFalse(self.outputs)

    def test_report_must_be_inside_run_and_readable(self):
        for report in (self.paths.runs_dir / "another" / "one", self.run_dir / "missing"):
            self.tasks[1] = _candidate("one", report)
            with self.assertRaisesRegex(ValueError, "report_artifact_ref"):
                self.build()
        self.assertFalse(self.outputs)

    def test_truncation(self):
        self.reports["three"] = b"x" * 5000
        pack, meta_path = self.build(max_total_chars=300)
        self.assertTrue(pack.truncated)
        rows = json.loads(self.outputs[meta_path])["candidates"]
        self.assertEqual([row["truncated"] for row in rows], [True, False, False])
        self.assertEqual(rows[0]["report_sha256"], hashlib.sha256(self.reports["three"]).hexdigest())
        body = self.outputs[pack.pack_path].split("## Candidate A\n")[1].split("\n\n## Candidate B")[0]
        self.assertEqual(len(body), 2000)
        self.assertTrue(body.endswith("\n... [truncated]"))


def test_arena_pack_round_trip(tmp_path: Path):
    run_dir = tmp_path / "run-1"
    run_dir.mkdir()
    ledger = Mock()
    ledger.get_run.return_value = {"objective": "Choose a design"}
    tasks = []
    for name in ("one", "two"):
        report = run_dir / f"{name}.md"
        report.write_text(f"Plan {name}", encoding="utf-8")
        tasks.append(_candidate(name, report))
    ledger.list_tasks.return_value = tasks
    target = "competing_group:arch"
    pack = blind_review.build_blind_review_pack("run-1", target=target, ledger=ledger, paths=Mock(runs_dir=tmp_path))
    headers = blind_review.parse_blind_review_pack_metadata(pack.pack_path, max_stream_bytes=65536)
    manifest = json.loads(pack.manifest_path.read_text(encoding="utf-8"))
    assert headers["review_target"] == manifest["review_target"] == target
    assert headers["diff_sha256"] == manifest["diff_sha256"] == pack.diff_sha256
    pointer = json.loads((run_dir / "arena" / "arch.meta.json").read_text(encoding="utf-8"))
    assert "candidates" not in pointer and pointer["latest_binding_sha256"] == pack.arena_binding_sha256
    meta = json.loads((run_dir / "arena" / "snapshots" / pack.arena_binding_sha256 / "meta.json").read_bytes())
    assert meta["pack_path"] == str(pack.pack_path)
    assert meta["pack_sha256"] == hashlib.sha256(pack.pack_path.read_bytes()).hexdigest()
