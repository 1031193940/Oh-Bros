"""Executable contracts for docs/dev/v0.5-speed-contracts.md §2 (offline)."""

import ast
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from functools import wraps
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from oh_bros.contracts import AcceptanceCriterion, ObservedReport, TaskBrief
from oh_bros.workspace.project_contract import ProjectContract


def put(root, name, body):
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    return path


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for key in ("HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "XDG_CACHE_HOME",
                "TMP", "TEMP", "TMPDIR", "UV_CACHE_DIR"):
        monkeypatch.setenv(key, str(tmp_path))
    for key in ("OH_BROS_DEPTH", "OH_BROS_SUBAGENT", "PLUGIN_DATA", "OH_BROS_HOST_MODEL",
                "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_CONFIG_COUNT"):
        monkeypatch.delenv(key, raising=False)
    for key, sub in (("DATA_DIR", "data"), ("CONFIG_DIR", "config"), ("CACHE_DIR", "cache"),
                     ("WORKTREE_ROOT", "trees")):
        monkeypatch.setenv("OH_BROS_" + key, str(tmp_path / sub))
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    monkeypatch.setenv("UV_OFFLINE", "1")
    monkeypatch.setenv("PIP_NO_INDEX", "1")
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))


def criterion(name, cmd=None, mode="must_pass"):
    if cmd is None:
        cmd = f'"{sys.executable}" -c "raise SystemExit(0)"'
    return AcceptanceCriterion(id=name, text=name, check=cmd, mode=mode)


@pytest.fixture
def pack_args(tmp_path):
    root = tmp_path / "repo"
    put(root, "src/core.py", 'def total(price: int):\n    """Sum prices."""\n    return price + 47\n')
    put(root, "src/broken.py", "def broken(\n")
    put(root, "src/view.ts", "export function drawInvoice() { return 57; }\n")
    put(root, "use.py", "from src.core import total\n\ndef invoice():\n    return total(812)\n")
    put(root, "outer.py", "from use import invoice\nvalue = invoice()\n")
    put(root, "notes.txt", "UNIQUE_ADDITIONAL_BODY\n")
    return dict(work_dir=root, project_root=root, base_commit="a" * 40,
                brief=TaskBrief(goal="inspect", write_scope=["src/*.py"], files=["src/view.ts", "notes.txt"]),
                contract=ProjectContract(), cache_dir=tmp_path / "packs",
                all_checks=[criterion("frozen-suite", "echo locked"), criterion("gate-money", "echo gates")],
                baseline_map={"frozen-suite": {"exit_code": 1, "failed_cases": ["old.py::test_debt"]}})


def test_pack_bytes_identity_cache_and_key_inputs(pack_args, monkeypatch):
    from oh_bros.workspace.context_pack import ContextPack, build_context_pack

    pack = build_context_pack(**pack_args)
    assert isinstance(pack, ContextPack) and not pack.cache_hit
    assert re.fullmatch("[0-9a-f]{24}", pack.pack_id)
    assert read_json(pack_args["cache_dir"] / (pack.pack_id + ".json"))["rendered_markdown"] == pack.rendered_markdown
    cold = build_context_pack(**(pack_args | {"cache_dir": None}))
    assert (cold.pack_id, cold.rendered_markdown.encode()) == (pack.pack_id, pack.rendered_markdown.encode())
    brief = pack_args["brief"]
    for change in ({"base_commit": "b" * 40}, {"max_chars": 4000}, {"max_lines_per_file": 2},
                   {"all_checks": []}, {"baseline_map": {}}, {"brief": brief.model_copy(update={"files": []})},
                   {"brief": brief.model_copy(update={"write_scope": []})}):
        assert build_context_pack(**(pack_args | change)).pack_id != pack.pack_id
    with monkeypatch.context() as m:
        m.setattr(ast, "parse", lambda *a, **kw: pytest.fail("parsed source on cache hit"))
        reordered = brief.model_copy(update={"files": brief.files[::-1]})
        hit = build_context_pack(**(pack_args | {"brief": reordered}))
    assert hit.cache_hit and hit.pack_id == pack.pack_id
    assert hit.rendered_markdown.encode() == pack.rendered_markdown.encode()
    pack_args["base_commit"] = None
    content_key = build_context_pack(**pack_args).pack_id
    put(pack_args["work_dir"], "notes.txt", "changed body and length")
    assert build_context_pack(**pack_args).pack_id != content_key


def test_pack_filters_explicit_secret_paths_ignored_directories_and_escape(pack_args, tmp_path):
    from oh_bros.workspace.context_pack import build_context_pack

    root = pack_args["work_dir"]
    forbidden = [".env", "keys/private.pem", *[f"{d}/hidden.py" for d in
                 (".git", ".venv", "node_modules", "__pycache__", ".oh-bros-cargo-target")]]
    for rel in forbidden:
        put(root, rel, "PRIVATE_FIXTURE_BYTES\n")
    outside = put(tmp_path / "external", "leak.py", "ESCAPED_FIXTURE_BYTES\n")
    link = root / "linked"
    if os.name == "nt":
        import _winapi

        _winapi.CreateJunction(str(outside.parent), str(link))
    else:
        link.symlink_to(outside.parent, target_is_directory=True)
    forbidden.append("linked/leak.py")
    pack_args["brief"].files.extend(forbidden)
    pack = build_context_pack(**pack_args)
    assert "src/core.py" in pack.included_files
    assert not set(forbidden).intersection(pack.included_files)
    assert all(s not in pack.model_dump_json() for s in ("PRIVATE_FIXTURE_BYTES", "ESCAPED_FIXTURE_BYTES"))


def test_pack_bodies_symbols_one_hop_and_effective_rubric(pack_args):
    from oh_bros.workspace.context_pack import build_context_pack

    pack = build_context_pack(**pack_args, include_callers=True)
    assert set(pack.included_files) >= {"src/core.py", "src/broken.py", "src/view.ts", "notes.txt"}
    defs = {d["name"]: d for d in pack.symbol_definitions}
    symbol = defs["total"]
    assert symbol["file"] == "src/core.py" and symbol["line"] == 1 and symbol["kind"]
    assert "price" in symbol["signature"] and "Sum prices." in symbol["doc"]
    assert defs["drawInvoice"]["file"] == "src/view.ts"
    refs = json.dumps(pack.symbol_callers)
    assert all(t in refs for t in ("total", "use.py", "total(812)", "line")) and "outer.py" not in refs
    checks = {c["id"]: (c["mode"], c["cmd"]) for c in pack.grading_checks}
    assert checks == {"frozen-suite": ("must_pass", "echo locked"), "gate-money": ("must_pass", "echo gates")}
    assert pack.baseline_excerpts["frozen-suite"]["exit_code"] == 1
    for token in ("return price + 47", "UNIQUE_ADDITIONAL_BODY", "total(812)", "old.py::test_debt",
                  "frozen-suite", "gate-money", "must_pass", "echo locked", "echo gates"):
        assert token in pack.rendered_markdown


def test_pack_strict_budget_priority_and_file_line_limit(pack_args):
    from oh_bros.workspace.context_pack import build_context_pack

    put(pack_args["work_dir"], "notes.txt", "EXTRA_START\n" + "secondary\n" * 5000 + "EXTRA_TAIL\n")
    for limit in (1, 43, 2400):
        pack = build_context_pack(**pack_args, max_chars=limit)
        assert pack.truncated and pack.char_count == len(pack.rendered_markdown) <= limit
    assert all(s in pack.rendered_markdown for s in ("echo locked", "old.py::test_debt", "return price + 47"))
    pack = build_context_pack(**pack_args, max_lines_per_file=1)
    assert "`5002 lines`" in pack.rendered_markdown
    assert "EXTRA_START" not in pack.rendered_markdown and "EXTRA_TAIL" not in pack.rendered_markdown


def test_prompt_and_observed_report_defaults():
    from oh_bros.quality.report_parser import render_worker_prompt

    heading = "## Pre-Hydrated Workspace Context (Host-Verified)"
    args = dict(task_id="example", attempt=1, workspace_dir=".")
    brief = TaskBrief(goal="inspect")
    assert heading not in render_worker_prompt(brief, **args)
    prompt = render_worker_prompt(brief, **args, context_pack_markdown="Host fixture text")
    assert prompt.index(heading) < prompt.index("Host fixture text")
    obs = ObservedReport(agent_id="stub", family="stub", cwd=".", exit_code=0, duration_s=0)
    assert obs.context_pack_ref is None and obs.context_pack_cache_hit is False


@pytest.fixture
def lab(tmp_path, monkeypatch, request):
    from oh_bros import bench, mcp_server, runner
    from oh_bros.paths import ensure_dirs, resolve_paths
    from oh_bros.storage.sqlite_ledger import Ledger

    root = tmp_path / "repo"
    files = {"core.py": "answer = 17\n", "tests/check.py": "print('FAILED tests/check.py::test_answer')\nraise SystemExit(1)\n"}
    head = bench._init_git_repo(root, {**files, **getattr(request, "param", {})})
    paths = resolve_paths()
    ensure_dirs(paths)
    db = Ledger(paths.db_path)
    agent = bench._seed_agent(db)
    agent.capabilities.append("resume")
    db.save_agent_record(agent)
    monkeypatch.setattr(mcp_server.DiscoveryEngine, "discover", lambda *a, **kw: [agent])
    return SimpleNamespace(repo=root, head=head, paths=paths, db=db, runner=runner, server=mcp_server)


def task(lab, name, agent="codex", **fields):
    row, _ = lab.db.prepare_task(run_id="phase1", request_id=name, project_root=str(lab.repo),
                                 brief=TaskBrief(goal=name, **fields), agent_id=agent, family=agent,
                                 model="flagship-model", effort="high", provider_channel="codex:default")
    return row["task_id"]


def test_pool_fixed_path_capacity_reuse_and_venv_lifetime(lab, tmp_path):
    from oh_bros.workspace import worktree_pool as wt

    pool = wt.WorktreePool(lab.db, lab.paths)
    pool.max_pool = 1
    args = dict(repo_root=lab.repo, base_commit=lab.head)
    bucket = wt._pool_bucket(lab.repo, lab.paths)
    owner = task(lab, "slot-owner")
    with patch.object(wt, "_run_git", wraps=wt._run_git) as git:
        slot, warm = pool.acquire(**args, target_dir=tmp_path / "first", lease_mode="task", task_id=owner)
    adds = [call.args[1] for call in git.call_args_list if "add" in call.args[1]]
    assert len(adds) == 1 and str(slot) in adds[0] and (os.name != "nt" or "core.longpaths=true" in adds[0])
    assert not warm and slot.parent == bucket and re.fullmatch(r"slot-[0-9a-f]{10}", slot.name)
    payload = read_json(pool._lock_path(bucket, slot))
    assert (payload["task_id"], payload["lease_mode"]) == (owner, "task")
    second, warm = pool.acquire(**args, target_dir=tmp_path / "overflow")
    assert second == tmp_path / "overflow" and not warm
    pool.release(**args, work_dir=second, poisoned=True)
    marker = put(slot, ".venv/sentinel", "warm")
    pool.release(**args, work_dir=slot)
    assert pool.acquire(**args, target_dir=tmp_path / "next") == (slot, True)
    assert marker.read_text() == "warm"
    pool.release(**args, work_dir=slot, poisoned=True)
    assert not slot.exists()
    dedicated, warm = pool.acquire(**args, target_dir=tmp_path / "cold", allow_pool=False)
    assert dedicated == tmp_path / "cold" and not warm
    put(dedicated, ".venv/sentinel", "stale absolute path")
    pool.release(**args, work_dir=dedicated)
    moved, warm = pool.acquire(**args, target_dir=tmp_path / "unused")
    assert warm and moved.parent == bucket and not (moved / ".venv").exists()


def test_task_lease_liveness_ignores_pid_and_requires_finalization(lab, tmp_path, monkeypatch):
    from oh_bros.workspace import worktree_pool as wt

    tid = task(lab, "persistent")
    lock = put(tmp_path, "slot.lock", json.dumps(dict(pid=555, task_id=tid, lease_mode="task")))
    monkeypatch.setattr(wt, "pid_is_alive", lambda pid: False)
    assert wt.WorktreePool(None, lab.paths)._lock_is_live(lock)
    pool = wt.WorktreePool(lab.db, lab.paths)
    for state, integrated, live in (("running", 0, True), ("failed", 0, True), ("accepted", 0, True),
                                    ("accepted", 1, False), ("cancelled", 0, False)):
        with closing(sqlite3.connect(lab.paths.db_path)) as conn, conn:
            conn.execute("UPDATE tasks SET state=?, integrated=? WHERE task_id=?", (state, integrated, tid))
        assert pool._lock_is_live(lock) is live, (state, integrated)
    for invalid in (None, "missing-row"):
        lock.write_text(json.dumps(dict(pid=555, task_id=invalid, lease_mode="task")))
        assert pool._lock_is_live(lock)


def test_hydrate_warm_stamp_and_each_invalidation(tmp_path, monkeypatch):
    from oh_bros.workspace import hydrate

    work = tmp_path / "work"
    put(work, "uv.lock", "v1")
    put(work, "pyproject.toml", "")
    calls = []
    cfg = ProjectContract()
    cfg.hydration.python.verify_editable_root = False

    def sync(argv, *, cwd, **kwargs):
        assert argv[:2] == ["fixture-uv", "sync"]
        calls.append(cwd)
        bindir = hydrate.worktree_venv_bin(cwd)
        put(bindir, "python.exe" if os.name == "nt" else "python", "")
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(hydrate.shutil, "which", lambda name: "fixture-uv" if name == "uv" else None)
    monkeypatch.setattr(hydrate, "_run_cmd", sync)
    for drift in ("initial", "lockfile", "path", "python_version", "contract", "missing_interpreter"):
        if drift == "lockfile":
            put(work, "uv.lock", "v2")
        elif drift == "path":
            work = Path(shutil.copytree(work, tmp_path / "moved"))
        elif drift == "python_version":
            stamp = work / ".venv/.oh-bros-hydrate.stamp"
            stamp.write_text(json.dumps(read_json(stamp) | {"python_version": "0.0"}))
        elif drift == "contract":
            cfg.hydration.python.extra_args = [*cfg.hydration.python.extra_args, "--offline"]
        elif drift == "missing_interpreter":
            (hydrate.worktree_venv_bin(work) / ("python.exe" if os.name == "nt" else "python")).unlink()
        args = dict(work_dir=work, project_root=work, attempt_dir=tmp_path / "attempt", read_only=False, contract=cfg)
        before = len(calls)
        assert hydrate.hydrate_workspace(**args).ok and len(calls) == before + 1, drift
        stamp = read_json(work / ".venv/.oh-bros-hydrate.stamp")
        assert stamp["work_dir"] == str(work.resolve())
        assert all(stamp[k] for k in ("python_version", "lockfile_digest", "contract_digest"))
        hit = hydrate.hydrate_workspace(**args)
        assert hit.ok and hit.steps_run == ["uv_sync:warm_hit"] and len(calls) == before + 1


def test_portal_real_overlay_differential_baseline_and_tampering(tmp_path):
    from oh_bros.quality.selfcheck_portal import SelfCheckPortal
    from oh_bros.quality.verifier import freeze_test_paths

    work, attempt = tmp_path / "repo", tmp_path / "attempt"
    attempt.mkdir()
    frozen = put(work, "tests/check.py", "print('FAILED tests/t.py::test_old')\nraise SystemExit(1)\n")
    freeze = freeze_test_paths(source_root=work, run_dir=tmp_path / "run", frozen_paths=["tests/**"])
    cmd = f'"{sys.executable}" tests/check.py'
    checks = [criterion("strict", cmd), criterion("delta", cmd, "no_regression")]
    args = dict(work_dir=work, project_root=work, checks=checks, contract=ProjectContract(),
                freeze_dir=freeze, baseline_map={"delta": {"exit_code": 1, "failed_cases": ["tests/t.py::test_old"]}},
                extra_env={})
    portal = SelfCheckPortal(attempt_dir=attempt)
    request, output = attempt / "SELFCHECK_REQUEST", attempt / "selfcheck_result.json"
    assert portal.poll_and_run(**args) is None and not output.exists()
    request.touch()
    first = portal.poll_and_run(**args)
    assert read_json(output) == first and not request.exists()
    assert not first["all_passed"] and not first["test_tampering_detected"]
    records = {c["id"]: c for c in first["checks"]}
    assert records["delta"]["passed"] and not records["strict"]["passed"]
    assert records["strict"]["exit_code"] == 1 and records["strict"]["duration_s"] >= 0
    assert "test_old" in records["strict"]["excerpt"] and "newly_failed_cases" in first
    frozen.write_text("raise SystemExit(0)\n")
    request.touch()
    second = portal.poll_and_run(**args)
    assert read_json(output) == second and second["seq"] == first["seq"] + 1
    assert second["test_tampering_detected"] and not second["all_passed"]
    assert not next(c for c in second["checks"] if c["id"] == "strict")["passed"]


@pytest.mark.parametrize("limit", [1, 4])
def test_portal_concurrent_consumption_atomic_publication_and_cap(tmp_path, limit):
    from oh_bros.quality.selfcheck_portal import SelfCheckPortal

    attempt, work = tmp_path / "attempt", tmp_path / "repo"
    attempt.mkdir()
    request, output = attempt / "SELFCHECK_REQUEST", attempt / "selfcheck_result.json"
    counter = tmp_path / "counter"
    script = put(work, "count.py", "from pathlib import Path\n"
                 f"assert not Path({str(request)!r}).exists()\n"
                 f"with Path({str(counter)!r}).open('a') as f: f.write('1')\n")
    args = dict(work_dir=work, project_root=work, checks=[criterion("counter", f'"{sys.executable}" "{script}"')],
                contract=ProjectContract(), freeze_dir=None, baseline_map={}, extra_env={})
    portal = SelfCheckPortal(attempt_dir=attempt, **({"max_requests": 1} if limit == 1 else {}))
    gate = threading.Barrier(2)

    def poll():
        gate.wait(timeout=10)
        return portal.poll_and_run(**args)

    published = []
    replace = os.replace
    rename = os.rename

    def watch(fn):
        @wraps(fn)
        def wrapped(src, dst, *a, **kw):
            if Path(dst) == output:
                published.append(read_json(Path(src)))
            return fn(src, dst, *a, **kw)
        return wrapped

    with patch.object(os, "replace", watch(replace)), patch.object(os, "rename", watch(rename)):
        request.touch()
        with ThreadPoolExecutor(2) as workers:
            futures = [workers.submit(poll) for _ in range(2)]
            replies = [f.result(timeout=15) for f in futures]
        first = read_json(output)
        assert first["all_passed"] and replies.count(None) == 1 and first in replies
        request.touch()
        for _ in range(1, limit):
            assert portal.poll_and_run(**args)["all_passed"]
            request.touch()
        capped = portal.poll_and_run(**args)
        assert capped == read_json(output) and capped["seq"] == first["seq"] + limit
        assert capped["capped"] and not capped["all_passed"] and capped["error"] == "selfcheck_request_limit_exceeded"
    assert published[0] == first and published[-1] == capped and len(published) == limit + 1
    assert counter.read_text() == "1" * limit
    assert not request.exists() and portal.poll_and_run(**args) is None


def test_prepare_persists_access_sensitive_heal_default_and_explicit_limits(lab):
    assert TaskBrief(goal="legacy").max_inner_heal == 0
    for access in ("read_only", "write"):
        for value in (None, 0, 1, 3):
            name = f"{access}-{value}"
            raw = lab.server.oh_bros_prepare("prepare", name, str(lab.repo), name, risk="low", access=access,
                                             agent="codex", tier="flagship", write_scope=[f"{name}.py"],
                                             **({} if value is None else {"max_inner_heal": value}))
            receipt = json.loads(raw)
            assert receipt["ok"], receipt
            brief = json.loads(lab.db.get_task(receipt["task_id"])["brief_json"])
            assert brief["max_inner_heal"] == ((2 if access == "write" else 0) if value is None else value)


@pytest.mark.parametrize("fault", ["clean", "test_tampering_detected", "head_moved", "reparse_violations",
                                  "revert_failures", "scope_violations", "missing", "empty"])
def test_auto_handoff_uses_previous_attempt_evidence(lab, fault):
    from oh_bros.contracts import ClaimedReport, TaskExecutionResult, TaskState

    tid = task(lab, "prior", access="write", write_scope=["core.py"])
    args = dict(task_id=tid, bucket_key="codex:default", pid=os.getpid())
    lab.db.enqueue_task_wait(**args)
    attempt, slot = lab.db.try_claim_queued_attempt(**args)
    folder = lab.paths.runs_dir / "phase1" / "tasks" / tid / f"a{attempt}"
    folder.mkdir(parents=True, exist_ok=True)
    patchfile = folder / "diff.patch"
    if fault != "missing":
        patchfile.write_text("" if fault == "empty" else
                             "diff --git a/core.py b/core.py\n--- a/core.py\n+++ b/core.py\n"
                             "@@ -1 +1 @@\n-answer = 17\n+answer = 42\n")
    evidence = {}
    if fault in ("test_tampering_detected", "head_moved"):
        evidence[fault] = True
    elif fault in ("scope_violations", "reparse_violations", "revert_failures"):
        evidence[fault] = ["outside.py"]
    result = TaskExecutionResult(run_id="phase1", task_id=tid, attempt=attempt, state=TaskState.FAILED,
                                 claimed=ClaimedReport(status="failed"), observed=ObservedReport(
                                     agent_id="codex", family="codex", cwd=str(lab.repo), exit_code=1,
                                     duration_s=1, diff_artifact_ref=str(patchfile), **evidence))
    assert lab.db.commit_attempt_result(result=result, slot_id=slot)
    receipt = json.loads(lab.server.oh_bros_decide("phase1", tid, lab.db.get_task(tid)["revision"], "reroute",
                                                   handoff_mode="auto", reroute_agent="codex"))
    assert receipt["ok"], receipt
    brief = json.loads(lab.db.get_task(tid)["brief_json"])
    assert brief["handoff_mode"] == ("carry_diff" if fault == "clean" else "clean_base")
    if fault == "clean":
        assert Path(brief["carry_patch_path"]).read_bytes() == patchfile.read_bytes()
    else:
        assert not brief["carry_patch_path"]


@pytest.fixture
def worker(lab, monkeypatch):
    """Use the real runner/ledger/verification; substitute only the model process payload."""
    adapter = lab.runner.get_adapter("codex", paths=lab.paths)
    turns = []
    scripts = {}
    report = "## Status\ndone\n## Summary\nfixture completed\n## Findings\n- none\n## Open Questions\n- none"

    def invocation(*, brief, cwd, attempt_dir, prompt_text, **kw):
        turns.append((brief.goal, prompt_text, attempt_dir))
        script = ("from pathlib import Path\nimport sys, time\n"
                  f"attempt = Path({str(attempt_dir)!r})\n"
                  "print('{\"type\":\"thread.started\",\"thread_id\":\"fixture-session\"}', flush=True)\n"
                  + scripts.get(brief.goal, "") + "\n" + f"(attempt/'fixture-report').write_text({report!r})")
        return SimpleNamespace(argv=[sys.executable, "-I", "-c", script], env=os.environ.copy(), cwd=cwd,
                               stdin_bytes=b"", last_message_file=attempt_dir / "fixture-report")

    monkeypatch.setattr(type(adapter), "build_invocation", lambda self, **kw: invocation(**kw))
    return SimpleNamespace(turns=turns, scripts=scripts)


def test_runner_persists_pack_cache_hit_and_omits_review_context(lab, worker, monkeypatch):
    from oh_bros.workspace import context_pack
    heading = "## Pre-Hydrated Workspace Context (Host-Verified)"
    for idx, role in enumerate(("explore", "explore", "verify_review")):
        if role == "verify_review":
            put(lab.repo, "core.py", "answer = 23\n")
            watch_phase(monkeypatch, context_pack, "build_context_pack", lab.runner, lambda: pytest.fail("review pack"))
        tid = task(lab, f"pack-{idx}", files=["core.py"], role=role,
                   review_target="workspace_diff" if role == "verify_review" else None)
        result = lab.runner.execute_task(tid, paths=lab.paths)
        assert result.state.value == "succeeded", result.observed.failure_detail
        obs = json.loads(lab.db.get_task(tid)["result_json"])["observed"]
        assert obs["context_pack_cache_hit"] is (idx == 1)
        if role == "verify_review":
            assert "+answer = 23" in worker.turns[-1][1]
            assert obs["context_pack_ref"] is None and heading not in worker.turns[-1][1]
        else:
            assert obs["context_pack_ref"] and heading in worker.turns[-1][1] and "answer = 17" in worker.turns[-1][1]
    assert list((lab.paths.cache_dir / "context_packs").glob("*.json"))


def test_runner_skips_empty_read_hydration_and_requests_task_lease_for_writes(lab, worker, monkeypatch):
    hydrate = lab.runner.hydrate_workspace
    acquire = lab.runner.WorktreePool.acquire
    calls, slots = [], []

    def track_hydration(**kw):
        calls.append(kw["read_only"])
        return hydrate(**kw)

    @wraps(acquire)
    def track_slot(self, **kw):
        slots.append(kw)
        return acquire(self, **kw)

    monkeypatch.setattr(lab.runner, "hydrate_workspace", track_hydration)
    monkeypatch.setattr(lab.runner.WorktreePool, "acquire", track_slot)
    obs = lab.runner.execute_task(task(lab, "zero"), paths=lab.paths).observed
    assert not calls and obs.phase_timings["hydrate_s"] == 0.0
    put(lab.repo, ".oh-bros.yaml", "verification:\n  frozen_checks:\n    - {id: locked, cmd: echo frozen-grade}\n"
        "  path_gates:\n    - {id: scoped, paths: [core.py], cmd: echo scope-grade}\n")
    writer = task(lab, "writer", access="write", write_scope=["core.py"])
    obs = lab.runner.execute_task(writer, paths=lab.paths).observed
    assert calls == [False] and slots[-1]["allow_pool"] is True and slots[-1]["lease_mode"] == "task"
    assert all(s in worker.turns[-1][1] for s in ("locked", "echo frozen-grade", "scoped", "echo scope-grade"))
    assert Path(obs.cwd).is_dir() and Path(obs.cwd).name.startswith("slot-")


@pytest.mark.parametrize("transport", ["cli", "acp"])
def test_runner_services_selfcheck_before_worker_exits(lab, worker, monkeypatch, tmp_path, transport):
    from oh_bros.bench import _seed_agent

    handshake = (
        "(attempt/'SELFCHECK_REQUEST').touch()\n"
        "deadline = time.monotonic() + 8\n"
        "while not (attempt/'selfcheck_result.json').exists() and time.monotonic() < deadline: time.sleep(.03)\n"
        "assert json.loads((attempt/'selfcheck_result.json').read_text())['all_passed']\n"
    )
    agent = "kimi-code" if transport == "acp" else "codex"
    _seed_agent(lab.db, agent)
    tid = task(lab, "handshake", agent=agent, access="write", write_scope=["core.py"],
               acceptance_criteria=[criterion("live")])
    attempt = lab.paths.runs_dir / "phase1" / "tasks" / tid / "a1"
    worker.scripts["handshake"] = "import json\n" + handshake
    if transport == "acp":
        # Replace only the wire peer. Real turn transport, polling and verification stay active.
        peer = put(tmp_path, "peer.py",
                   "import json, sys, time\nfrom pathlib import Path\n"
                   f"attempt = Path({str(attempt)!r})\n"
                   "opts = [{'id':'mode','name':'Mode','type':'select','currentValue':'default',\n"
                   "         'options':[{'value':'default','name':'Default'}]}]\n"
                   "for line in sys.stdin:\n"
                   "    req = json.loads(line)\n    if 'id' not in req: continue\n"
                   "    method = req.get('method')\n    result = {}\n"
                   "    if method == 'initialize': result = {'protocolVersion': 1, 'agentCapabilities': {}}\n"
                   "    if method == 'session/new': result = {'sessionId': 'stub', 'configOptions': opts, 'modes': "
                   "{'currentModeId':'default','availableModes':[{'id':'default','name':'Default'}]}}\n"
                   "    if method == 'session/set_config_option': result = {'configOptions': opts}\n"
                   "    if method == 'session/prompt':\n"
                   + "".join("        " + line + "\n" for line in handshake.splitlines())
                   + "        (attempt/'acp-checked').touch()\n        result = {'stopReason': 'end_turn'}\n"
                   "    print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':result}), flush=True)\n")
        launch = subprocess.Popen.__init__

        def local_peer(self, args, *a, **kw):
            if isinstance(args, (list, tuple)) and any(t in ("acp", "--acp") for t in args[1:]):
                args = [sys.executable, "-I", "-u", str(peer)]
            return launch(self, args, *a, **kw)

        monkeypatch.setattr(subprocess.Popen, "__init__", local_peer)
    assert lab.runner.execute_task(tid, paths=lab.paths).state.value == "succeeded"
    assert read_json(attempt / "selfcheck_result.json")["all_passed"]
    assert transport == "cli" or (attempt / "acp-checked").exists()


@pytest.mark.parametrize("fault", ["ordinary", "scope", "budget", "frozen", "reparse", "head"])
def test_runner_inner_heal_requires_clean_failed_check(lab, worker, monkeypatch, fault):
    check = criterion("broken", f'"{sys.executable}" tests/check.py')
    tid = task(lab, "heal", access="write", write_scope=["core.py", "tests/check.py"], max_inner_heal=1,
               frozen_paths=["tests/check.py"], max_changed_lines=1, acceptance_criteria=[check])
    worker.scripts["heal"] = {
        "scope": "Path('alien.py').write_text('x')", "budget": "Path('core.py').write_text('1\\n2\\n3\\n')",
        "frozen": "Path('tests/check.py').write_text('raise SystemExit(0)')",
    }.get(fault, "")
    if fault in ("reparse", "head"):
        observe = lab.runner.observe_workspace_changes

        def observed(*args, **kw):
            obs = observe(*args, **kw)
            if fault == "head":
                obs.head_moved = True
            else:
                obs.reparse_violations = ["unsafe-link"]
            return obs

        monkeypatch.setattr(lab.runner, "observe_workspace_changes", observed)
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state.value == "failed" and any(not c.passed for c in result.observed.checks)
    assert result.observed.inner_heal_rounds == int(fault == "ordinary")
    assert len(worker.turns) == (2 if fault == "ordinary" else 1)


def watch_phase(monkeypatch, module, name, runner, callback):
    """Cover both qualified calls and the runner's imported binding."""
    original = getattr(module, name)

    @wraps(original)
    def wrapped(*args, **kwargs):
        callback()
        return original(*args, **kwargs)

    for alias, value in list(vars(runner).items()):
        if value is original:
            monkeypatch.setattr(runner, alias, wrapped)
    monkeypatch.setattr(module, name, wrapped)


@pytest.mark.parametrize("phase", ["checkout", "hydration", "baseline", "pack", "verification", "inference"])
def test_shared_channel_is_exclusive_only_during_inference(lab, worker, monkeypatch, phase):
    from oh_bros.quality import baseline, verifier
    from oh_bros.workspace import hydrate

    put(lab.paths.config_dir, "preferences.yaml",
        "concurrency:\n  max_global: 4\n  max_per_account: 1\n  per_channel:\n    'codex:default': 1\n")
    put(lab.repo, ".oh-bros.yaml", "verification:\n  max_parallel_writers: 1\n  baseline_required: true\n")
    monkeypatch.setenv("OH_BROS_LEASE_WAIT_TIMEOUT_S", "0")
    parent = task(lab, "parent", access="write", write_scope=["core.py"], acceptance_criteria=[criterion("probe")])
    reader = task(lab, "reader", role="explore")
    writer = task(lab, "writer", access="write", write_scope=["other.py"])
    hooks = {"checkout": (lab.runner.WorktreePool, "acquire"), "hydration": (hydrate, "hydrate_workspace"),
             "baseline": (baseline, "ensure_baseline"), "verification": (verifier, "verify_with_frozen_overlay"),
             "inference": (lab.runner, "spawn_managed_process")}
    if phase == "pack":
        from oh_bros.workspace import context_pack

        hooks["pack"] = context_pack, "build_context_pack"
    main = threading.current_thread()
    results = {}

    def compete():
        if threading.current_thread() != main or results:
            return
        with ThreadPoolExecutor(1) as executor:
            for name, tid in (("reader", reader), ("writer", writer)):
                results[name] = executor.submit(lab.runner.execute_task, tid, paths=lab.paths).result(timeout=20)

    watch_phase(monkeypatch, *hooks[phase], lab.runner, compete)
    result = lab.runner.execute_task(parent, paths=lab.paths)
    assert result.state.value == "succeeded" and results.keys() == {"reader", "writer"}
    assert results["writer"].observed.failure_kind.value == "lease_timeout"
    if phase == "inference":
        assert results["reader"].observed.failure_kind.value == "lease_timeout"
        assert results["reader"].observed.queue_waited_s >= 0
    else:
        assert results["reader"].state.value == "succeeded", (phase, results["reader"].observed)
        assert any(goal == "reader" for goal, _, _ in worker.turns)


def test_lost_attempt_fence_during_hydration_aborts_before_inference(lab, worker, monkeypatch):
    from oh_bros.contracts import DecisionKind

    tid = task(lab, "fenced", access="write", write_scope=["core.py"])
    saw_loss = threading.Event()
    refresh = type(lab.db).refresh_lease

    @wraps(refresh)
    def heartbeat(self, *args, **kw):
        alive = refresh(self, *args, **kw)
        if not alive:
            saw_loss.set()
        return alive

    def cancel_during_prep(**kw):
        row = lab.db.get_task(tid)
        lab.db.record_decision(run_id="phase1", task_id=tid, expected_revision=row["revision"],
                               decision=DecisionKind.CANCEL, feedback="withdraw attempt")
        assert saw_loss.wait(5), "heartbeat did not notice the revoked attempt"
        return lab.runner.HydrationResult(ok=True)

    monkeypatch.setattr(type(lab.db), "refresh_lease", heartbeat)
    monkeypatch.setattr(lab.runner, "HEARTBEAT_INTERVAL_S", 0.02)
    monkeypatch.setattr(lab.runner, "hydrate_workspace", cancel_during_prep)
    try:
        lab.runner.execute_task(tid, paths=lab.paths)
    except lab.runner.ConflictError:
        pass  # A rejected stale commit is also a valid abort.
    assert saw_loss.is_set() and not worker.turns and lab.db.get_task(tid)["state"] == "cancelled"


def test_benchmark1_offline_cli_exercises_the_three_real_components(monkeypatch, capsys):
    from oh_bros import bench, cli
    from oh_bros.quality import selfcheck_portal
    from oh_bros.workspace import context_pack, hydrate, worktree_pool

    packs, slots, steps, checks = [], [], [], []

    def record(module, name, sink, **inject):
        original = getattr(module, name)

        @wraps(original)
        def traced(*a, **kw):
            result = original(*a, **{**inject, **kw})
            sink.append(result)
            return result

        if getattr(bench, name, None) is original:
            monkeypatch.setattr(bench, name, traced)
        monkeypatch.setattr(module, name, traced)

    # The offline benchmark's pack_ok gate explicitly checks caller extraction.
    record(context_pack, "build_context_pack", packs, include_callers=True)
    record(worktree_pool.WorktreePool, "acquire", slots)
    record(hydrate, "hydrate_workspace", steps)
    record(selfcheck_portal.SelfCheckPortal, "poll_and_run", checks)
    assert cli.main(["bench", "--suite", "benchmark1", "--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["ok"] and report["suites"]["benchmark1"]["ok"]
    assert any(p.cache_hit and any(not q.cache_hit and q.pack_id == p.pack_id and
               q.rendered_markdown == p.rendered_markdown for q in packs) for p in packs)
    assert any(warm and (path, False) in slots for path, warm in slots)
    assert any(h.ok and h.steps_run == ["uv_sync:warm_hit"] for h in steps)
    assert any(c and c["test_tampering_detected"] for c in checks if c and not c.get("capped"))
    assert any(c and c.get("capped") for c in checks)


def test_benchmark_live_agent_flags_reach_dispatch_without_launching_model(monkeypatch, capsys):
    from oh_bros import bench, cli

    calls = []
    monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: pytest.fail("parser test launched a process"))

    def offline_dispatch(**kwargs):
        calls.append(kwargs)
        return 0, {"ok": True}

    monkeypatch.setattr(bench, "run_bench", offline_dispatch)
    if hasattr(cli, "run_bench"):
        monkeypatch.setattr(cli, "run_bench", offline_dispatch)
    assert cli.main(["bench", "--suite", "benchmark1", "--live", "--agent", "codex", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["ok"] and len(calls) == 1
    assert (calls[0]["suite"], calls[0]["live"], calls[0]["agent"]) == ("benchmark1", True, "codex")
