"""PR4 verifies actual transport and the exact bytes of every anonymous report."""

import hashlib
import io
import json
import os
import sys
import threading
from dataclasses import replace
from types import SimpleNamespace

import pytest

import test_arena_pr2_dag_and_seal_spec as pr2
import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import bench, runner
from oh_bros.adapters.claude_code import ClaudeCodeAdapter
from oh_bros.contracts import AccessMode, NormalizedEvent, ObservedReport, TaskBrief
from oh_bros.execution.acp_bridge import ACPClientSession, AcpWriteReceipt, _packet_bytes, _prompt_packet
from oh_bros.quality import arena_delivery as delivery
from oh_bros.runtime_primitives import ManagedProcess, _write_stdin, spawn_managed_process

isolated = phase1.isolated
lab = phase1.lab
worker = phase1.worker
group = pr2.group


def sha(data):
    return hashlib.sha256(data).hexdigest()


@pytest.mark.parametrize("text,cap", [("文" * 65536, 65536), ("a\r\n😀\r\n" * 30, 9), ("a" * 130 + "😀", 7)])
def test_scalar_chunks(text, cap):
    raw = text.encode()
    chunks, parts = delivery.chunk_arena_body(raw, label="A", chunk_bytes=cap, chunk_lines=2)
    assert b"".join(parts.values()) == raw
    if cap == 65536:
        assert [c.utf8_bytes for c in chunks] == [65535] * 3 + [3]
    for chunk in chunks:
        data = parts[chunk.relative_path]
        assert data == raw[chunk.start_byte:chunk.end_byte] and chunk.sha256 == sha(data)
        assert len(data) <= cap and 0 < chunk.line_count <= 2
        assert data.decode() and not data.endswith(b"\r")


def test_waterfill_and_sections():
    bodies = {label: b"HEAD" + b"x" * (size - 8) + b"TAIL" for label, size in zip("ABC", [44060, 20696, 35489])}
    previews = delivery.build_symmetric_arena_preview(bodies, total_preview_bytes=70000)
    assert previews["B"].encode() == bodies["B"]
    assert len(previews["A"]) == len(previews["C"]) > len(previews["B"])
    assert sum(len(p.encode()) for p in previews.values()) <= 70000
    assert all(p.startswith("HEAD") and p.endswith("TAIL") for p in previews.values())
    sections = "## 目标对齐\n" + "中" * 5000 + "\n## Rationale\nreason"
    preview = delivery.build_symmetric_arena_preview({"A": sections.encode()}, total_preview_bytes=1024)["A"]
    assert preview.count("section_missing") == 5 and "reason" in preview and "中" in preview
    assert len(preview.encode()) <= 1024


def test_round_robin_keeps_rubric_and_hides_snapshot(group, lab):
    for name, n in (("alpha", 1200), ("bravo", 900)):
        (group / f"{name}.md").write_bytes(b"one\n" * n)
    pack, _ = pr2._build(lab, rubric="Cost\n\n## Candidate A\nAnd durability", max_total_chars=300)
    source, _ = pr2.blind.arena_prompt_source(group, pack.arena_binding_sha256)
    catalog = source[1]["arena_candidates"]
    plan = delivery.ArenaDeliveryPlan(
        "run", "judge", 1, "d", "r", "pack", "prompt", "chunks", "claude-code", "view",
        binding_sha256=pack.arena_binding_sha256,
        candidates={row["label"]: (row["full_bytes"], row["full_sha256"]) for row in catalog},
    )
    plan, bodies, parts = delivery.prepare_arena_chunks(plan, group, catalog)
    previews = delivery.build_symmetric_arena_preview(bodies, total_preview_bytes=300)
    prompt = pr2.blind.render_arena_mode_p_prompt(pack.pack_path, arena_source=source, previews=previews, plan=plan)
    sizes = ", ".join(f"{label} ({len(bodies[label])} bytes)" for label in ("Candidate A", "Candidate B"))
    assert f"Anonymous reports: {sizes}" in prompt.splitlines()
    paths = [plan.chunks[i - 1].relative_path for i in plan.round_robin_order]
    assert len(parts) == len(paths) == 5 and len(set(paths)) == 5
    assert [prompt.index(path) for path in paths] == sorted(prompt.index(path) for path in paths)
    assert [plan.chunks[i - 1].label for i in plan.round_robin_order[:4]] == ["Candidate A", "Candidate B"] * 2
    assert "And durability" in prompt and pack.arena_binding_sha256 not in prompt and "bodies/" not in prompt


def test_parallel_claude_results():
    adapter = ClaudeCodeAdapter()
    blocks = [{"type": "tool_result", "tool_use_id": str(i), "is_error": i == 3,
               "content": [{"type": "text", "text": str(i)}]} for i in range(5)]
    frame = {"type": "user", "message": {"content": blocks}}
    events = adapter.parse_event_line(json.dumps(frame))
    assert [(e.call_id, e.text, e.exit_code) for e in events] == [(str(i), str(i), int(i == 3)) for i in range(5)]
    frame["message"]["content"] = blocks[:1]
    assert adapter.parse_event_line(json.dumps(frame)).call_id == "0"


class ShortPipe(io.BytesIO):
    def write(self, data):
        return super().write(data[:3])


def test_short_write_broken_pipe_and_timeout(tmp_path):
    raw = b"abcdefgh"
    done = threading.Event()
    r = _write_stdin(ShortPipe(), raw, done=done)
    assert done.is_set() and r.completed and r.flush_ok and r.close_ok and r.payload_sha256 == sha(raw)
    assert r.written_bytes == r.expected_bytes == 8

    class Broken(ShortPipe):
        def write(self, data):
            if self.tell():
                raise BrokenPipeError
            return super().write(data)

    failure = _write_stdin(Broken(), raw)
    assert failure.completed and failure.close_ok and failure.written_bytes == 3
    assert not failure.flush_ok and failure.error_kind == "BrokenPipeError"
    spec = SimpleNamespace(stdin_bytes=raw)
    for invalid in (failure, replace(r, written_bytes=7), _write_stdin(io.BytesIO(), b"")):
        assert not runner._arena_cli_transport_ok("codex", raw.decode(), spec, tmp_path, invalid, [])
    proc = ManagedProcess(popen=None, stdin_receipt=r)
    snapshot = proc.collect_stdin_receipt(0)
    assert not snapshot.completed and snapshot.error_kind == "write_unconfirmed" and not r.error_kind


def test_stdin_receipt_after_drain(tmp_path):
    data = b"z" * (128 << 10)
    script = "import sys;sys.stdout.buffer.write(b'x'*32768);sys.stdout.flush();print(len(sys.stdin.buffer.read()))"
    proc = spawn_managed_process([sys.executable, "-I", "-c", script], cwd=tmp_path, stdin_bytes=data)
    try:
        out, err = proc.popen.communicate(timeout=10)
        assert out.strip() == b"x" * 32768 + b"131072" and not err
        r = proc.collect_stdin_receipt()
        assert r.completed and r.flush_ok and r.close_ok and r.written_bytes == len(data) and r.payload_sha256 == sha(data)
    finally:
        proc.terminate_tree()


def test_acp_receipts_do_not_wait_for_writer_exit(tmp_path):
    client = ACPClientSession(binary="", work_dir=tmp_path, attempt_dir=tmp_path, env={}, access=AccessMode.READ_ONLY,
                              sandbox_mode="", disable_shell_tools=True, watchdog=None, tracker=None,
                              events_file=tmp_path / "events", stderr_file=tmp_path / "err",
                              append_logs=False, lease_lost=threading.Event())
    client._mp = object()
    pipe = client._stdin_pipe = ShortPipe()
    writer = threading.Thread(target=client._stdin_writer, daemon=True)
    writer.start()
    try:
        for n in (1, 2):
            assert client._send_packet(_prompt_packet(n, "sid", "中文"))
            r = client._collect_prompt_receipt(n)
            assert r.request_id == n and r.confirms("sid", "中文") and writer.is_alive()
            assert not r.confirms("sid", "other") and not r.confirms("other", "中文")
            assert json.loads(pipe.getvalue().splitlines()[-1])["id"] == n
    finally:
        client._request_close_stdin()
        writer.join(2)


def read_events(filename, text, call="c", code=0, **extra):
    return (NormalizedEvent("tool_start", tool_name="Read", call_id=call, raw={"input": {"file_path": filename, **extra}}),
            NormalizedEvent("tool_end", call_id=call, text=text, exit_code=code))


def evaluate(observer, **kwargs):
    return observer.evaluate_delivery(**{"transport_ok": True, "view_verified": True,
                                         "post_run_chunks_intact": True, **kwargs})


@pytest.fixture
def observer(tmp_path):
    data = b"abc\n xyz\n"
    chunks, files = delivery.chunk_arena_body(data, label="A", chunk_lines=1)
    (tmp_path / "parts").mkdir()
    for name, part in files.items():
        (tmp_path / name).write_bytes(part)
    plan = delivery.ArenaDeliveryPlan("run", "judge", 1, "d", "r", "pack", "prompt", "chunks", "claude-code",
                                     tmp_path.name, chunks, [1, 2], "binding", {"A": (len(data), sha(data))})
    return delivery.ArenaDeliveryObserver(plan, tmp_path, "sid")


@pytest.mark.parametrize("case", ["exact", "numbered", "offset", "limit", "failed", "short", "tamper", "late",
                                  "wrong_sid", "prefix", "ambiguous", "reordered", "gap", "bad_sha"])
def test_observer(observer, case):
    first, second = observer.plan.chunks
    for ev in read_events(first.relative_path, "abc\n"):
        observer.observe(ev)
    assert not evaluate(observer).coverage_ok
    extra = {case: 0} if case in ("offset", "limit") else {"path": first.relative_path} if case == "ambiguous" else {}
    text = {"numbered": "  1| xyz\n", "short": " xyz", "prefix": "more xyz\n", "reordered": "2| xyz\n"}.get(case, " xyz\n")
    start, end = read_events(second.relative_path, text, "b", int(case == "failed"), **extra)
    observer.observe(start)
    observer.observe(replace(end, session_id="wrong") if case == "wrong_sid" else end,
                     round_id="old" if case == "late" else "r")
    if case == "tamper":
        (observer.view_dir / second.relative_path).write_bytes(b"other")
    if case == "gap":
        observer.plan = replace(observer.plan, chunks=[first, replace(second, start_byte=5)])
    if case == "bad_sha":
        observer.plan = replace(observer.plan, candidates={"A": (9, "bad")})
    result = evaluate(observer)
    assert result.coverage_ok == (case in ("exact", "numbered"))
    if result.coverage_ok:
        assert all(r.proof_kind == "exact_result" for r in result.receipts)
        assert not evaluate(observer, post_run_chunks_intact=False).coverage_ok
        assert not evaluate(observer, transport_ok=False).coverage_ok


def test_continuity_and_generic_refusal(observer):
    for e in read_events(observer.plan.chunks[0].relative_path, "abc\n"):
        observer.observe(e)
    for transport, new_sid, ok in [("claude-code", "sid", True), ("generic_cli", "sid", False),
                                    ("claude-code", "new", False)]:
        plan = replace(observer.plan, round_id="next", transport=transport)
        resumed = delivery.ArenaDeliveryObserver(plan, observer.view_dir, new_sid)
        resumed.inherit(observer)
        for e in read_events(plan.chunks[1].relative_path, " xyz\n", "2"):
            resumed.observe(e)
        assert evaluate(resumed).coverage_ok == ok


def test_kimi_file_pointer_and_jsonl(tmp_path):
    path = tmp_path / "prompt_in" / "task_prompt.md"
    path.parent.mkdir()
    prompt = "文" * 12001
    path.write_bytes(prompt.encode())
    arg = f"Use Read to read {path.as_posix()} and follow the task instructions there."
    spec = SimpleNamespace(argv=["kimi", "-p", arg, "--add-dir", str(path.parent)])
    events = read_events(str(path), prompt)
    check = runner._arena_cli_transport_ok
    assert check("kimi-cli", prompt, spec, tmp_path, None, events)
    assert not check("kimi-cli", prompt, spec, tmp_path, None, read_events(str(path), prompt[:-1]))
    path.write_bytes(b"tampered")
    assert not check("kimi-cli", prompt, spec, tmp_path, None, events)
    spec.stdin_bytes = b'{"event":"user","message":{"content":"ok"}}\n'
    receipt = _write_stdin(io.BytesIO(), spec.stdin_bytes)
    assert check("antigravity", "ok", spec, tmp_path, receipt, [])
    assert not check("antigravity", "bad", spec, tmp_path, receipt, [])


@pytest.fixture
def known_window(lab, monkeypatch):
    from oh_bros.contracts import ContextScopeBudgetOverride

    config = runner.load_context_budget_config(lab.paths)
    config.agents["codex"] = ContextScopeBudgetOverride.model_validate({
        "models": {"flagship-model": {"context_window_tokens": 262144}},
    })
    monkeypatch.setattr(runner, "load_context_budget_config", lambda *a, **k: config)
    return config


@pytest.mark.parametrize("case", ["fresh", "resume", "inline_cli", "acp_chunks"])
def test_kimi_chunk_fallback_and_controls(group, lab, monkeypatch, known_window, case):
    agent = bench._seed_agent(lab.db, "kimi-code")
    known_window.agents[agent.agent_id] = known_window.agents["codex"]
    inline = case == "inline_cli"
    if inline:
        for name in ("alpha.md", "bravo.md"):
            phase1.put(group, name, "Short proposal")
    pack, _ = pr2._build(lab, max_total_chars=None if inline else 300)
    sid = "previous" if case == "resume" else None
    tid = phase1.task(lab, "judge", agent=agent.agent_id, role="verify_review", review_target=pr2.TARGET,
                      background="Cost", upstream_refs=[str(pack.pack_path)], resume_session_id=sid,
                      session_mode="resume" if sid else "fresh")
    if sid:
        with lab.db._tx(immediate=True) as conn:
            conn.execute("UPDATE tasks SET session_id=? WHERE task_id=?", (sid, tid))
    report = ("## Status\ndone\n## Summary\nCandidate A ranks above Candidate B on Cost.\n"
              "Rubric coverage: free-text acknowledged\nVerdict: pass\n## Findings\n- none\n## Open Questions\n- none")
    calls, invocations = [], []

    def acp(*, work_dir, prompt_text, resume_session_id, **kwargs):
        calls.append(resume_session_id)
        if case != "acp_chunks":
            return runner.ACPTurnResult(fallback_to_cli=True, fallback_reason="pre-turn failure")
        events = []
        for path in (work_dir / "parts").glob("*.md"):
            events.extend(read_events("parts/" + path.name, path.read_bytes().decode(), path.name))
        packet = _packet_bytes(_prompt_packet(1, "s", prompt_text))
        return runner.ACPTurnResult(exit_code=0, session_id="s", events=events, final_text=report,
                                    prompt_receipt=AcpWriteReceipt(1, "s", sha(packet), flushed=True))

    def invocation(*, cwd, prompt_text, **kwargs):
        invocations.append(prompt_text)
        return SimpleNamespace(argv=[sys.executable, "-I", "-c", f"print({report!r})", "-p", prompt_text],
                               env=os.environ.copy(), cwd=cwd, stdin_bytes=b"", last_message_file=None)

    adapter = runner.get_adapter(agent.agent_id, paths=lab.paths)
    monkeypatch.setattr(adapter, "build_invocation", invocation)
    monkeypatch.setattr(runner, "get_adapter", lambda *a, **k: adapter)
    monkeypatch.setattr(runner, "run_acp_turn", acp)
    result = runner.execute_task(tid, paths=lab.paths)
    obs = result.observed
    assert calls == [sid] and len(invocations) == int(inline), obs.failure_detail
    doc = json.loads((group / "tasks" / tid / "a1" / "arena_delivery.json").read_bytes())
    assert doc["arena_delivery_digest"] == obs.arena_delivery_digest
    if inline or case == "acp_chunks":
        assert result.state == "succeeded" and obs.review_coverage_ok and obs.review_verdict == "pass", doc
        assert obs.arena_delivery_mode == ("full_inline" if inline else "chunks")
        return

    assert result.state == "failed" and "reroute" in obs.failure_detail and "ACP" in obs.failure_detail
    assert obs.review_target == pr2.TARGET and obs.arena_coverage_version == 2
    assert obs.arena_binding_sha256 == pack.arena_binding_sha256
    assert obs.arena_delivery_mode == doc["mode"] == "unavailable"
    assert doc["transport"] == doc["rounds"][-1]["transport"] == "kimi-cli"
    assert not doc["receipts"] and not doc["rounds"][-1]["transport_ok"]
    assert obs.arena_candidates_covered == 0 and obs.arena_candidates_total == 2
    assert sorted(obs.arena_missing_labels) == ["Candidate A", "Candidate B"]
    assert "arena_chunk_transport_unavailable" in obs.arena_coverage_reasons
    assert not obs.review_coverage_ok and obs.review_verdict == "unverified"
    assert result.digest.startswith("[oh-bros] arena=0/2 cov=false verdict=unverified")
    key = runner.mode_breaker_key(agent.agent_id, agent.version, "read_only", obs.sandbox_mode_used)
    breaker = lab.db.get_breaker(key)
    assert breaker is None or breaker.state == "closed"


def test_codex_arena_fills_empty_stdin_before_dispatch(group, lab, worker, known_window):
    pack, _ = pr2._build(lab)
    tid = phase1.task(lab, "judge", role="verify_review", review_target=pr2.TARGET,
                      background="Cost", upstream_refs=[str(pack.pack_path)])
    worker.scripts["judge"] = "(attempt / 'received').write_bytes(sys.stdin.buffer.read())"
    runner.execute_task(tid, paths=lab.paths)
    _, prompt, attempt = worker.turns[-1]
    payload = prompt.encode()
    assert payload and (attempt / "received").read_bytes() == payload
    doc = json.loads((attempt / "arena_delivery.json").read_bytes())
    dispatch = doc["rounds"][-1]
    assert doc["mode"] == "full_inline" and dispatch["transport_ok"]
    assert dispatch["write_receipt"]["written_bytes"] == len(payload)
    assert dispatch["write_receipt"]["payload_sha256"] == doc["prompt_sha256"] == sha(payload)


@pytest.mark.parametrize("labels,evidence,ok", [
    ("AB", "[ac:R1] Candidate A costs less.", True),
    ("AB", "[ac:R1] Costs less.", False),
    ("AB", "Candidate A costs less.", False),
    ("ABC", "[ac:R1] Candidate A costs less than Candidate B.", False),
])
def test_inline_pairwise_comparison_requires_named_candidate_and_criterion(labels, evidence, ok):
    brief = TaskBrief(goal="Compare", role="verify_review", review_target=pr2.TARGET,
                      acceptance_criteria=[{"id": "R1", "text": "Cost"}])
    meta = {"arena_candidates": json.dumps([{"label": f"Candidate {label}"} for label in labels])}
    obs = ObservedReport(agent_id="codex", family="codex", cwd=".", exit_code=0, duration_s=0)
    evaluation = delivery.ArenaDeliveryEvaluation(
        coverage_ok=True, delivery_mode="full_inline", delivery_digest="digest", candidates_total=len(labels),
        candidates_covered=len(labels), missing_labels=[], reasons=[], receipts=[], delivered_sha256="delivered",
    )
    report = f"## Status\ndone\n## Summary\nVerdict: pass\n## Coverage\n- {evidence}"
    runner._stamp_arena_review(brief, report, meta, obs, evaluation)
    assert obs.review_coverage_ok is ok
    assert obs.review_verdict == ("pass" if ok else "unverified")


@pytest.mark.parametrize("mode", ["full_inline", "chunks", "fallback", "unavailable", "overflow"])
def test_runner_delivery_and_fresh_fallback(group, lab, monkeypatch, mode, known_window):
    pack, meta = pr2._build(lab, max_total_chars=None if mode in ("full_inline", "overflow") else 300)
    if mode == "overflow":
        monkeypatch.setitem(known_window.worker.prompt_bytes_by_role, "verify_review", 14000)
        assert not pack.truncated
        mode = "chunks"
    frozen = meta.read_bytes(), pack.pack_path.read_bytes(), pack.manifest_path.read_bytes()
    tid = phase1.task(lab, "judge", role="verify_review", review_target=pr2.TARGET,
                      background="Cost", upstream_refs=[str(pack.pack_path)])
    adapter = runner.get_adapter("codex", paths=lab.paths)
    dispatches = []
    report = ("## Status\ndone\n## Summary\nCandidate A ranks above Candidate B on Cost.\n"
              "Rubric coverage: free-text acknowledged\nVerdict: pass\n## Findings\n- none\n## Open Questions\n- none")

    def invocation(*, cwd, prompt_text, attempt_dir, **kwargs):
        dispatches.append(json.loads((attempt_dir / "arena_view.json").read_bytes()))
        script = """import sys, json
from pathlib import Path
sys.stdin.buffer.read()
print(json.dumps({"type":"thread.started","thread_id":"s"}))
"""
        if len(dispatches) == 1:
            script += """for path in Path('parts').glob('*.md'):
    item = dict(type="tool_call", tool="Read", id=path.name, arguments=dict(path=path.as_posix()))
    print(json.dumps(dict(type="item.started", item=item)))
    item.update(output=path.read_bytes().decode(), exit_code=0)
    print(json.dumps(dict(type="item.completed", item=item)))
"""
        if mode == "fallback" and len(dispatches) == 1:
            script += "print('CreateProcessAsUserW failed: 5 (Access is denied.)\\n'*3, file=sys.stderr);sys.exit(1)"
        else:
            script += f"print(json.dumps(dict(type='item.completed', item=dict(type='agent_message', text={report!r}))))"
        return SimpleNamespace(argv=[sys.executable, "-I", "-c", script], env=os.environ.copy(), cwd=cwd,
                               stdin_bytes=prompt_text.encode(), last_message_file=None)

    monkeypatch.setattr(adapter, "build_invocation", invocation)
    monkeypatch.setattr(runner, "get_adapter", lambda *a, **k: adapter)
    if mode == "fallback":
        monkeypatch.setattr(runner, "IS_WINDOWS", True)
        monkeypatch.setattr(runner, "resolve_sandbox_mode", lambda **k: (runner.SANDBOX_NATIVE, "fixture"))
        monkeypatch.setattr(runner, "_codex_unelevated_configured", lambda env: False)
    if mode == "unavailable":
        monkeypatch.setattr(adapter, "agent_id", "generic_cli")
    result = runner.execute_task(tid, paths=lab.paths)
    obs = result.observed
    attempt = group / "tasks" / tid / "a1"
    assert (attempt / "arena_delivery.json").is_file(), obs.failure_detail
    doc = json.loads((attempt / "arena_delivery.json").read_bytes())
    assert doc["delivery_id"] == dispatches[-1]["delivery_id"]
    assert doc["rounds"][-1]["write_receipt"]["payload_sha256"] == doc["prompt_sha256"]
    assert obs.arena_delivery_digest == doc["arena_delivery_digest"] == sha(
        f"{pack.arena_binding_sha256}:{tid}:1:{doc['delivery_id']}:{doc['delivered_sha256']}".encode())
    assert frozen == (meta.read_bytes(), pack.pack_path.read_bytes(), pack.manifest_path.read_bytes())
    if mode == "fallback":
        assert len(dispatches) == 2 and dispatches[0]["delivery_id"] != dispatches[1]["delivery_id"]
        assert not doc["receipts"] and not obs.review_coverage_ok
    else:
        assert obs.arena_delivery_mode == mode, doc
        assert obs.review_coverage_ok == (mode != "unavailable"), (doc, obs.arena_coverage_reasons)
        assert obs.review_verdict == ("unverified" if mode == "unavailable" else "pass")
        if mode == "chunks":
            assert len(doc["receipts"]) == 2 and len(dispatches[0]["expected_files"]) == 2
