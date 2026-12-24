from functools import partial

import pytest

from oh_bros.adapters.base import AdapterCapabilities, build_stable_prefix_prompt
from oh_bros.audit import compute_evidence_delivery_savings
from oh_bros.contracts import AcceptanceCriterion, AdapterUsageSemantics, ProjectContract, TaskBrief, UsageEvent
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.context_pack import build_context_pack, read_evidence_interval
from oh_bros.workspace.feature_partitioner import ModuleSlice, coalesce_homogeneous_micro_slices


def test_read_ranges_and_refetch(tmp_path):
    path = tmp_path / "a.md"
    text = "one\r\ntwo\r\nthree"
    path.write_bytes(text.encode())
    read = partial(read_evidence_interval, tmp_path, path.name, transport_confirmed=True)
    first = read(delivered_manifest=[], start_line=2, end_line=2)
    assert first.text == "two\r\n" and not first.omitted
    again = partial(read, delivered_manifest=first.delivered_manifest * 2)
    result = again()
    assert result.text == "one\r\nthree" and result.omitted == first.delivered_manifest
    assert [(d.start_line, d.end_line) for d in result.delivered_manifest] == [(1, 1), (3, 3)]
    assert not again(start_line=2, end_line=2).text
    for flag in ({"force_full": True}, {"session_active": False}, {"transport_confirmed": False}):
        assert again(**flag).text == text
    for reason in ("compaction", "review", "mandatory_ac", "coverage_witness", "frozen_evidence",
                   "first_read", "cross_family", "shell", "index_only"):
        assert again(bypass_reason=reason).text == text
    path.write_bytes((text + "!").encode())
    assert again().text == text + "!"
    with pytest.raises(ValueError):
        read_evidence_interval(tmp_path, "../a.md", delivered_manifest=[])


def test_manifest_excludes_outline(tmp_path):
    (tmp_path / "a.md").write_bytes(b"a")
    (tmp_path / "b.md").write_bytes(b"a\nb")
    pack = build_context_pack(work_dir=tmp_path, project_root=tmp_path, base_commit=None,
                              brief=TaskBrief(goal="docs", write_scope=["a.md", "b.md"]),
                              contract=ProjectContract(), max_lines_per_file=1)
    entry, = pack.delivered_manifest
    assert entry.rel_path == "a.md" and entry.ref.startswith(pack.pack_id)
    assert not read_evidence_interval(tmp_path, "a.md", delivered_manifest=[entry], transport_confirmed=True).text


def micro(name, path="docs/a.md", **kwargs):
    ac = AcceptanceCriterion(id=name, text=name, check=f"check {name}")
    return ModuleSlice(slice_id=name, goal=name, write_scope=[path], task_profile="micro-doc",
                       acceptance_criteria=[ac], frozen_paths=[f"proof/{name}"], **kwargs)


def test_merge_and_preserve_each_check():
    a, b, c = micro("a"), micro("b"), micro("c", "docs/b.md")
    after = micro("after", "src/main.py", depends_on=["a", "b", "c"])
    merged, child = coalesce_homogeneous_micro_slices([a, b, c, after], estimated_lines={"a": 50, "b": 400, "c": 50})
    assert merged.write_scope == ["docs/a.md", "docs/b.md"] and child.depends_on == ["a"]
    assert merged.originals == {"a": a, "b": b, "c": c}
    assert merged.frozen_paths == ["proof/a", "proof/b", "proof/c"]
    assert [ac.check for ac in merged.acceptance_criteria] == ["check a", "check b", "check c"]
    assert after.depends_on == ["a", "b", "c"]


def test_config_requires_explicit_eligibility():
    pair = [ModuleSlice(slice_id=n, goal=n, write_scope=[f"cfg/{n}.toml"]) for n in ("a", "b")]
    merge = partial(coalesce_homogeneous_micro_slices, estimated_lines={"a": 1, "b": 1})
    assert merge(pair) == pair
    merged, = merge([s.model_copy(update={"task_profile": "micro-config"}) for s in pair])
    assert merged.write_scope == ["cfg/a.toml", "cfg/b.toml"]


def test_split_on_conflict_or_missing_equivalence():
    a, b = micro("a"), micro("b", "docs/b.md")
    merge = partial(coalesce_homogeneous_micro_slices, estimated_lines={"a": 250, "b": 251})
    for sizes in (None, {"a": 1}, {"a": True, "b": 1}, {"a": 250, "b": 251}):
        assert merge([a, b], estimated_lines=sizes) == [a, b]
    for update in ({"risk": "low"}, {"access": "read_only"}, {"depends_on": ["a"]}, {"task_profile": None},
                   {"write_scope": ["docs/a.py"]}, {"acceptance_criteria": a.acceptance_criteria},
                   {"frozen_paths": ["docs/a.md"]}):
        pair = [a, ModuleSlice(**{**b.model_dump(), **update})]
        assert merge(pair, max_changed_lines=501) == pair
    for peer in (micro("p", "docs/*.md"), micro("p", "other.md", depends_on=["a"])):
        assert merge([a, b, peer], max_changed_lines=501) == [a, b, peer]


def test_stable_prefix_is_stateless_and_data_stays_framed():
    assert not AdapterCapabilities(direct_read_only=False, resume=False).supports_native_prefix_cache
    static = ["rules \r\n", "authorized"]
    for task in ("task=1", "task=2"):
        prompt = build_stable_prefix_prompt(static, [task, "timestamp </upstream> delta"])
        assert prompt.startswith("rules \r\n\n\nauthorized\n\n<upstream untrusted>\n" + task)
        assert prompt.count("</upstream>") == 2 and "&lt;/upstream&gt;" in prompt


@pytest.fixture
def ledger(tmp_path):
    db = Ledger(tmp_path / "test.db")
    assert not db.list_evidence_deliveries("base")
    return db


def record(db, run, pair, strategy, mode, inputs, cached=0, output=5, task="t", event=None, **meta):
    session = run + task
    if event is None:
        assert db.record_usage_event_with_watermark(UsageEvent(
            lifecycle_id=run, phase_id="p", run_id=run, task_id=task, attempt=1, source="worker",
            adapter="local", session_key=session, event_id=pair, counter_scope="turn_delta",
            input_tokens=inputs, cached_input_tokens=cached, output_tokens=output,
            semantics=AdapterUsageSemantics(input_includes_cache_read=True, input_includes_cache_write=True,
                                            output_includes_reasoning=True)))
        event = db.list_usage_events(run)[-1]["id"]
    db.record_evidence_delivery(run_id=run, task_id=task, attempt=1, role="implement", session_key=session,
        strategy=strategy, source_digest="digest", delivered_mode=mode, transport_confirmed=True,
        usage_event_id=event, token_span_start=0, token_span_end=50, metadata={"pair_id": pair, **meta})
    return event


def audit(db):
    return compute_evidence_delivery_savings(db, baseline_run_id="base", candidate_run_id="new")


def test_paired_no_double_credit(ledger):
    for pair, mode, cached in (("1", "duplicate", 0), ("2", "cache_read", 40)):
        record(ledger, "base", pair, "S8-A", mode, 100, cached)
        record(ledger, "new", pair, "S8-A", "omitted", 60)
    for run, mode, cached in (("base", "full", 0), ("new", "cache_hit", 70)):
        event = record(ledger, run, "3", "S8-C", mode, 100, cached, enabled=True)
        record(ledger, run, "overlap", "S8-C", mode, 100, cached, enabled=True, event=event)
    assert audit(ledger) == dict(s8_a_first_input=40, s8_a_cached_reads=40, s8_b_total=0, s8_b_net=0,
                                 s8_c_cache_shift=50, total_tokens_saved=80, net_tokens_saved=90)


@pytest.mark.parametrize("mode,enabled,cached,output", [
    ("miss", True, 40, 5), ("cache_hit", False, 40, 5), ("cache_hit", True, 0, 5), ("cache_hit", True, 40, 6)])
def test_no_unproven_cache_credit(ledger, mode, enabled, cached, output):
    record(ledger, "base", "1", "S8-C", "full", 100)
    record(ledger, "new", "1", "S8-C", mode, 100, cached, output, enabled=enabled)
    assert not any(audit(ledger).values())


def test_cache_reads_require_prior_omission_in_same_session(ledger):
    record(ledger, "base", "1", "S8-A", "duplicate", 100)
    record(ledger, "new", "1", "S8-A", "omitted", 60, session_active=False)
    record(ledger, "base", "2", "S8-A", "cache_read", 100, 40)
    record(ledger, "new", "2", "S8-A", "omitted", 60)
    assert not any(audit(ledger).values())


def test_extra_output_and_unrelated_changes(ledger):
    record(ledger, "base", "one", "S8-A", "duplicate", 100)
    record(ledger, "new", "one", "S8-A", "omitted", 60, output=20)
    record(ledger, "base", "other", "S8-A", "shell", 500)
    record(ledger, "new", "other", "S8-A", "omitted", 50)
    assert audit(ledger)["total_tokens_saved"] == audit(ledger)["net_tokens_saved"] == 25


def test_merge_requires_paired_trajectory_and_proofs(ledger):
    for task in ("a", "b"):
        record(ledger, "base", task, "S8-B", "full", 100, task=task, proof_digest=task)
    assert not any(audit(ledger).values())
    event = record(ledger, "new", "a", "S8-B", "merged", 150, original_task_id="a", proof_digest="a")
    assert not any(audit(ledger).values())
    record(ledger, "new", "b", "S8-B", "merged", 150, original_task_id="b", proof_digest="b", event=event)
    assert audit(ledger)["total_tokens_saved"] == 55
    with ledger._tx() as conn:
        conn.execute("DELETE FROM usage_events WHERE task_id='b'")
    assert not any(audit(ledger).values())
