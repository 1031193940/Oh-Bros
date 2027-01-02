"""Slice 2 regressions for V5 projection, physical evidence and immutable worktree overlays."""

import ast
import hashlib
import os
import sqlite3
import subprocess
import sys
from contextlib import contextmanager

import pytest

from oh_bros.contracts import AcceptanceCriterion, FileDelivery, TaskBrief
from oh_bros.paths import OhBrosPaths, ensure_state_dirs
from oh_bros.quality import blind_review
from oh_bros.quality.blind_review import _build_self_contained_context, sanitize_blind_review_preserving_paths
from oh_bros.quality.context_projection import (
    compose_worker_prompt, format_delivery_notice, worst_case_delivery_notice_bytes,
)
from oh_bros.quality.report_parser import _evidence_pack, render_worker_prompt
from oh_bros.storage import code_index
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import context_pack as cp, index_source, safe_io
from oh_bros.workspace.project_contract import ProjectContract

_PROMPT = dict(task_id="t", attempt=1, workspace_dir=".")


def build(root, brief, **opts):
    args = dict(work_dir=root, project_root=root, base_commit=None, brief=brief,
                contract=ProjectContract(), pack_version="v5")
    return cp.build_context_pack(**(args | opts))


@pytest.fixture
def paths(tmp_path, monkeypatch):
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    cache = tmp_path / "cache"
    data = tmp_path / "data"
    paths = OhBrosPaths(data, tmp_path / "cfg", cache, data / "db", data / "runs", cache / "wt", tmp_path / "plugin")
    ensure_state_dirs(paths)
    return paths


def test_giant_dual_caps_and_ranked_round_robin(tmp_path):
    for name, lines in (("a.py", 9500), ("b.py", 3800)):
        (tmp_path / name).write_bytes("".join(f"def helper_{i}():\n    return '雪'\n" for i in range(lines // 2)).encode())
    brief = TaskBrief(goal="repair helper_1899", background="helper_1500", files=["b.py", "a.py"])
    pack = build(tmp_path, brief, max_chars=4000, max_utf8_bytes=3600, max_lines_per_file=12)
    md = pack.rendered_markdown
    assert pack.char_count == len(md) <= 4000 and len(md.encode()) <= 3600
    assert pack.truncated and not pack.mandatory_overflow
    assert pack.mandatory_skeleton_bytes == len(pack.blocks[0].content.encode())
    assert md.count("more symbols across 2 files") == md.count("### Targeted Code Excerpts") == 1
    assert md.count("function helper_1899\nL3001-3002: function helper_1500") == 2
    for path, total in (("a.py", 9500), ("b.py", 3800)):
        assert md.count(f"#### `{path}` (L1 skeleton)") == 1
        assert f"L3799-L3800 of {total}" in md


def test_skeleton_fence_growth_elision_and_actual_overflow(tmp_path):
    (tmp_path / "a.md").write_bytes(("# Title\n# 雪 ```` ticks\n" + "text\n" * 100).encode())
    brief = TaskBrief(goal="title", files=["a.md"])
    full = build(tmp_path, brief)
    skeleton = full.blocks[0].content
    assert skeleton.count("`````") == 2
    assert full.mandatory_skeleton_bytes == len(skeleton.encode())
    # The second line lengthens both fences and needs space for the reserved aggregate footer.
    reserve = len("\n... (+2 more symbols across 1 files; use Read/Grep or file_outline)")
    for key, size in (("max_chars", len(skeleton)), ("max_utf8_bytes", len(skeleton.encode()))):
        exact = build(tmp_path, brief, **{key: size + reserve})
        short = build(tmp_path, brief, **{key: size + reserve - 1})
        assert exact.blocks[0].content == skeleton and "ticks" not in short.rendered_markdown
        assert short.deliveries[0].representation == "outline" and short.truncated
    tiny = build(tmp_path, brief, max_utf8_bytes=50)
    assert tiny.rendered_markdown == "### L1 Compact Skeletons\n... (elided)"
    assert tiny.truncated and not tiny.mandatory_overflow and not tiny.delivered_manifest
    assert tiny.deliveries[0].representation == "omitted" and tiny.deliveries[0].rendered_bytes == 0
    assert build(tmp_path, brief, max_chars=tiny.char_count - 1).mandatory_overflow


def test_four_step_trim_and_skeleton_only_demotion(tmp_path):
    ac = AcceptanceCriterion(id="unit", text="unit", check="run-suite")
    brief = TaskBrief(goal="inspect", background="notes", files=["a.py", "b.txt"], acceptance_criteria=[ac])
    (tmp_path / "a.py").write_bytes(b"def visible(): pass\n")
    (tmp_path / "b.txt").write_bytes(b"body\n" * 200)
    pack = build(tmp_path, brief, all_checks=[ac], baseline_map={"unit": {"passed": True}})
    args = dict(**_PROMPT, deliveries=pack.deliveries,
                context_pack_markdown=pack.rendered_markdown + "\n### Indexed 1-Hop References\nsite")
    result = compose_worker_prompt(brief, **args)
    assert "(see Acceptance Criteria above)" in result.prompt_text
    order = ("reverse_callers", "background", "baseline", "file_bodies")
    for count in range(1, 5):
        result = compose_worker_prompt(brief, **args, max_utf8_bytes=result.utf8_bytes - 1)
        assert result.dropped_sections == order[:count]
    assert "### Grading Checks" in result.prompt_text and "### L1 Compact Skeletons" in result.prompt_text
    assert "Targeted Code Excerpts" not in result.prompt_text
    assert [d.representation for d in result.deliveries] == ["outline", "omitted"]
    assert all(d.rendered_bytes == 0 and d.reason == "prompt_budget_trimmed" for d in result.deliveries)
    assert [d.representation for d in pack.deliveries] == ["full", "ranges"]
    only = compose_worker_prompt(brief, **_PROMPT, context_pack_markdown=pack.blocks[1].content, max_utf8_bytes=1)
    assert only.dropped_sections == ("background",)


def test_unified_goal_pool_clamps_and_orders_receipts(tmp_path):
    source = ("def noise():\n    return 0\n" * 50 + "def main_function():\n" + "    pass\n" * 80
              + "    def _pack_coverage():\n        return 42\n" + "    pass\n" * 35)
    (tmp_path / "z.py").write_bytes(source.encode())
    (tmp_path / "b.txt").write_bytes(b"other\n")
    (tmp_path / "a.txt").write_bytes(b"first\n")
    brief = TaskBrief(goal="repair main_function and _pack_coverage", background="noise",
                      files=["b.txt", "z.py"], write_scope=["a.txt"])
    pack = build(tmp_path, brief, max_lines_per_file=20)
    spans = [(m.rel_path, m.start_line, m.end_line) for m in pack.delivered_manifest]
    assert spans == [("a.txt", 1, 1), ("z.py", 101, 110), ("z.py", 182, 191), ("b.txt", 1, 1)]
    assert "    def _pack_coverage():" in pack.rendered_markdown and "def noise():" not in pack.rendered_markdown
    assert pack.included_files == ["a.txt", "b.txt", "z.py"]
    assert [d.path for d in pack.deliveries] == pack.included_files
    assert all(b.priority == 3 for b in pack.blocks if b.path)
    sent = []
    rewritten = _evidence_pack(pack.rendered_markdown, brief, pack.delivered_manifest, [], sent)
    assert [m.rel_path for m in sent] == ["a.txt", "b.txt"]
    assert next(b.content for b in pack.blocks if b.path == "z.py") in rewritten


@pytest.mark.parametrize("eol", [b"\n", b"\r\n", b"\r"])
def test_dynamic_fences_trailing_eol_and_physical_evidence(tmp_path, eol):
    data = eol.join(["a\u2028b\u2029c".encode(), b"````", b"### Baseline", b"last", b""])
    for name in ("x.md", "y.md"):
        (tmp_path / name).write_bytes(data)
    brief = TaskBrief(goal="edit", access="write", write_scope=["x.md", "y.md"])
    old = build(tmp_path, brief, pack_version="v4", max_utf8_bytes=1)
    assert old == build(tmp_path, brief, pack_version="v4")
    pack = build(tmp_path, brief, max_lines_per_file=4)
    for tested in (old, pack):
        assert [m.end_line for m in tested.delivered_manifest] == [4, 4]
    read = cp.read_evidence_interval(tmp_path, "x.md", delivered_manifest=[], start_line=2, end_line=2)
    assert read.text == "````" + eol.decode()
    assert pack.rendered_markdown.count("last\n`````") == 2
    sent = []
    rendered = _evidence_pack(pack.rendered_markdown, brief, pack.delivered_manifest, [], sent)
    assert len(sent) == 1 and rendered.count("last\n`````") == 1
    assert rendered.endswith("Identical source above: " + sent[0].ref)
    malformed = pack.rendered_markdown.replace("last\n`````", "last\n``````")
    assert _evidence_pack(malformed, brief, pack.delivered_manifest, [], []) == malformed


def test_partial_notice_and_prefix_roles():
    long_path = "界" * 120
    deliveries = [FileDelivery(path=long_path, representation=kind, reason="v5_targeted_range")
                  for kind in ("outline", "omitted", "unavailable", "ranges") for _ in range(20)]
    notice = format_delivery_notice(deliveries)
    assert "ranges=[" + "界" * 85 + "..." in notice and notice.count("+4 more") == 4
    assert 12000 < len(notice.encode()) < worst_case_delivery_notice_bytes()
    assert not format_delivery_notice([FileDelivery(path="a", representation="ranges"),
                                       FileDelivery(path=" ", representation="ranges", reason="v5_targeted_range")])
    for role in ("explore", "design", "implement", "verify_review", "verify_ui"):
        brief = TaskBrief(goal="inspect", role=role, access="write" if role == "implement" else "read_only")
        text = render_worker_prompt(brief, **_PROMPT, delivery_notice=notice, context_pack_markdown="data",
                                    supports_native_prefix_cache=True)
        assert "partial physical-line excerpts" in text and "unseen lines and callers" in text
        assert (text.index("Required Final Response") < text.index("Assignment:")) == (not role.startswith("verify"))


def test_index_disabled_no_walk_no_sqlite_strict_single_observation(tmp_path, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("unexpected repository walk, index, database, or legacy read")

    monkeypatch.setattr(cp, "_safe_walk_files", forbidden)
    monkeypatch.setattr(cp, "_read_text_safe", forbidden)
    monkeypatch.setattr(index_source, "sync_code_index", forbidden)
    monkeypatch.setattr(sqlite3, "connect", forbidden)
    for path, suffix in (("bad.py", b"\xff"), ("nul.py", b"\x00"), ("test.py", b"")):
        (tmp_path / path).write_bytes(b"def sensitive(): pass\n" + suffix if suffix else b"def clean(): pass\n")
    original = safe_io.read_file_stable_dual_digest
    seen = []

    def observe(root, resolved, rel, **kwargs):
        assert kwargs["strict_utf8_no_nul"] and kwargs["require_single_link"]
        seen.append(rel)
        return original(root, resolved, rel, **kwargs)

    monkeypatch.setattr(safe_io, "read_file_stable_dual_digest", observe)
    brief = TaskBrief(goal="inspect", files=["bad.py", "nul.py"])
    pack = build(tmp_path, brief, include_callers=True, all_checks=[
        AcceptanceCriterion(id="t", text="check", check="pytest test.py")])
    assert seen == ["bad.py", "nul.py", "test.py"]
    assert not pack.code_index_used and "sensitive" not in pack.model_dump_json()
    assert all(d == FileDelivery(path=d.path, representation="unavailable", reason="unreadable")
               for d in pack.deliveries[:2])
    assert [s["name"] for s in pack.symbol_definitions] == ["clean"]


def test_pinned_batches_scoped_pages_and_review_exclusion(tmp_path, paths, monkeypatch):
    root = tmp_path / "repo"
    root.mkdir()
    files = [f"src_{i}.py" for i in range(60)]
    for path in files:
        (root / path).write_bytes(b"# source\n")
    (root / files[0]).write_bytes(b"def alpha_target(): pass\n")
    (root / "check.py").write_bytes(b"def check_only(): pass\n")
    for path in ("a.py", "b.py", "z.py"):
        (root / path).write_bytes(b"alpha_target()\n" * 320)
    calls = []
    query = code_index.query_pinned_connection

    def spy(conn, meta, snap, paths, request, **kwargs):
        calls.append((conn, request))
        return query(conn, meta, snap, paths, request, **kwargs)

    monkeypatch.setattr(code_index, "query_pinned_connection", spy)
    opts = dict(paths=paths, code_index_enabled=True, allowed_paths=["src_*.py", "check.py", "z.py"],
                all_checks=[AcceptanceCriterion(id="unit", text="run", check="pytest check.py")])
    brief = TaskBrief(goal="trace alpha_target", role="explore", files=files)
    pack = build(root, brief, **opts)
    assert pack.code_index_used and pack.callers_partial
    assert len({conn for conn, _ in calls}) == 1
    assert [q["limit"] for _, q in calls] == [60, 1, 200, 200, 200, 200]
    assert {q["symbol"] for _, q in calls if "symbol" in q} == {"alpha_target"}
    assert len(pack.symbol_callers) == 20 and {c["file"] for c in pack.symbol_callers} == {"z.py"}
    assert {s["name"] for s in pack.symbol_definitions} == {"alpha_target", "check_only"}
    for fields in ({"review_target": "integration"}, {"extra_instructions": "# Blind Review Pack"}):
        calls.clear()
        review = TaskBrief(goal=brief.goal, role="verify_review", files=files, **fields)
        result = build(root, review, **opts, include_callers=True)
        assert not result.symbol_callers and all(q["op"] == "file_outline" for _, q in calls)


def test_blind_paths_and_body_redaction(tmp_path):
    rel = "src/oh_bros/adapters/codex.py"
    headers = (f"diff --git a/{rel} b/{rel}\nrename from {rel}\nrename to {rel}\n"
               f"--- a/{rel}\n+++ b/{rel}\n")
    patch = headers + '@@ -1 +1 @@\n-# codex\n+token = "abcdef"\n'
    raw = patch + f"#### `{rel}` (codex)\nAuthor: Someone\nSummary: codex\n"
    clean = sanitize_blind_review_preserving_paths(raw)
    assert headers in clean and "#### `src/oh_bros/adapters/[REDACTED_AUTHOR].py` ([REDACTED_AUTHOR])" in clean
    assert "abcdef" not in clean and "Someone" not in clean and clean.count("codex") == 6
    hunk = "@@ -1 +1 @@\n--- a/codex.py\n+++ b/codex.py\n+-----BEGIN PRIVATE KEY-----\n+hidden\n+-----END PRIVATE KEY-----"
    assert sanitize_blind_review_preserving_paths(hunk, kind="diff").endswith(
        "+++ b/[REDACTED_AUTHOR].py\n+[REDACTED_SECRET]"
    )
    (tmp_path / rel).parent.mkdir(parents=True)
    (tmp_path / rel).write_bytes(b'def example():\n    return "codex"\n')
    text, _, _ = _build_self_contained_context(tmp_path, [(rel, patch)])
    assert f"#### `{rel}`" in text and 'return "[REDACTED_AUTHOR]"' in text


@pytest.mark.parametrize("opener,closer", [
    ("```md", "```"), ("````python", "`````"), (" \t`````", "  `````\t"),
    ("  ~~~text", "~~~~"), ("\t```", None),
])
@pytest.mark.parametrize("kind", ["auto", "pack"])
def test_fenced_headers_are_always_body(opener, closer, kind):
    heading = "#### `src/codex.py`"
    fake = f"{heading}\rdiff --git a/src/codex.py b/src/codex.py\nrename to src/codex.py"
    raw = f"{opener}\r\n{fake}\n``\n~~~ more\n```extra\n{heading}"
    if closer:
        raw += f"\r\n{closer}\r{heading}"
    clean = sanitize_blind_review_preserving_paths(raw, kind=kind, paths=["src/codex.py"])
    assert clean.count("[REDACTED_AUTHOR]") == 5
    assert clean.count("codex") == int(bool(closer))
    assert clean.endswith(heading if closer else "#### `src/[REDACTED_AUTHOR].py`")


@pytest.mark.parametrize("suffix", [
    "", " (L1 skeleton)", " (preview — partial excerpt, inspect unseen lines via Read/Grep)",
    " (targeted physical lines L17-L21 of 50 — partial excerpt, inspect unseen lines via Read/Grep)",
])
@pytest.mark.parametrize("kind", ["auto", "pack"])
def test_pack_heading_requires_exact_suffix_and_included_path(kind, suffix):
    rel = "src/oh_bros/adapters/codex.py"
    header = f"#### `{rel}`{suffix}"
    raw = f"@@ helper\r\n{header}\r{header} (codex)\n#### `private/codex.py`"
    clean = sanitize_blind_review_preserving_paths(raw, kind=kind, paths=[rel.replace("/", "\\")])
    assert clean.startswith(f"@@ helper\r\n{header}\r") and clean.count("codex") == 1
    assert clean.count("[REDACTED_AUTHOR]") == 3


@pytest.mark.parametrize("sep", ["\v", "\f", "\x85", "\u2028", "\u2029"])
@pytest.mark.parametrize("kind", ["auto", "diff"])
def test_hunk_only_ends_at_physical_valid_git_header(kind, sep):
    start = "--- a/codex.py\r\n+++ b/codex.py\r@@ -1 +1 @@\n"
    end = "diff --git a/codex.py b/codex.py\r\n+++ b/codex.py"
    body = (f"+```md\n-``` \n+x{sep}{end}\n--- a/codex.py\nrename from codex.py\nrename to codex.py\n"
            "#### `codex.py`\n```\ndiff --git a/codex.py b/other.py\n+++ b/codex.py\r")
    clean = sanitize_blind_review_preserving_paths(start + body + end, kind=kind, paths=["codex.py"])
    assert clean == start + body.replace("codex", "[REDACTED_AUTHOR]") + end


def test_review_secret_precedence_across_headers_and_escaped_git_quotes():
    secret = "sk-" + "x" * 20
    assignment = 'codex api_key = "leakedvalue"'
    raw = f'diff --git a/codex b/{secret}\n#### `{assignment}`\n'
    for allowed in (None, ["codex", secret, assignment]):
        clean = sanitize_blind_review_preserving_paths(raw, paths=allowed)
        assert secret not in clean and "leakedvalue" not in clean and "codex" not in clean
        assert clean.count("[REDACTED_SECRET]") == 2
    quoted = r'diff --git "a/src/token=\"secret1234\".py" "b/src/codex.py"' + "\r\n"
    clean = sanitize_blind_review_preserving_paths(quoted, paths=['src/token="secret1234".py', "src/codex.py"])
    assert "secret1234" not in clean and "codex" not in clean and "[REDACTED_SECRET]" in clean
    assert clean.endswith("\r\n")


@pytest.mark.parametrize("author", ["", "Author: "])
@pytest.mark.parametrize("middle", ["", "#### `src/codex.py`\n"])
def test_multiline_key_survives_neither_author_nor_header_boundary(author, middle):
    raw = f"{author}-----BEGIN PRIVATE KEY-----\nMIIESECRET\n{middle}MORE\n-----END PRIVATE KEY-----\r\nend"
    clean = sanitize_blind_review_preserving_paths(raw)
    marker = "[REDACTED_AUTHOR]" if author else "[REDACTED_SECRET]"
    assert clean == marker + "\r\nend"


def test_strict_git_quoted_rename_and_path_validation():
    old, new = r'src/\351\233\252/codex.py', 'src/new codex.py'
    patch = (f'diff --git "a/{old}" "b/{new}"\nrename from "{old}"\nrename to "{new}"\n'
             f'--- "a/{old}"\n+++ "b/{new}"\n')
    assert sanitize_blind_review_preserving_paths(patch, kind="diff", paths=["src/雪/codex.py", new]) == patch
    for bad in (r"\q", r"\400", r"\12", r"\377", r"\\", r"\t", r"\177", r"\000"):
        assert "codex" not in sanitize_blind_review_preserving_paths(f'rename from "src/{bad}/codex.py"')
    for bad in ("/codex.py", "C:/codex.py", "../codex.py", "x//codex.py", "x/./codex.py", "x/\x7fcodex.py"):
        assert "codex" not in sanitize_blind_review_preserving_paths(f"#### `{bad}`", paths=[bad])
    assert "codex" not in sanitize_blind_review_preserving_paths("#### `codex`\nrename to prose codex.py")


def test_git_delta_keeps_both_rename_paths_after_final_render(tmp_path, paths, monkeypatch):
    old, new = "src/codex.py", "src/codex-old.py"
    headers = f"diff --git a/{old} b/{new}\nrename from {old}\nrename to {new}\n--- a/{old}\n+++ b/{new}"
    patch = headers + '\n@@ -1 +1 @@\n-codex\n+token = "supersecret"\n'
    ledger = Ledger(paths.db_path)
    ledger.ensure_run("delta", str(tmp_path))
    monkeypatch.setattr(blind_review, "_resolve_git_state_ref", lambda *args: "a" * 40)
    monkeypatch.setattr(blind_review, "_run_git", lambda *args: subprocess.CompletedProcess([], 0, "b" * 40))
    monkeypatch.setattr(blind_review, "_workspace_diff_git", lambda *args: (patch, {new}))
    monkeypatch.setattr(blind_review, "_build_self_contained_context", lambda *args, **kw: ("", 0, False))
    text = blind_review.build_git_delta_review_pack(ledger, "delta", tmp_path, "git:" + "a" * 40, paths=paths)
    assert headers in text and "-[REDACTED_AUTHOR]" in text
    assert "supersecret" not in text and "[REDACTED_SECRET]" in text


def test_v4_markdown_and_signature_fences_do_not_close_early(tmp_path):
    rel = "codex.md"
    body = "```md\n```\n#### `codex.md`\n"
    (tmp_path / rel).write_bytes(body.encode())
    pack = build(tmp_path, TaskBrief(goal="edit", files=[rel]), pack_version="v4")
    assert f"````md\n{body}````" in pack.rendered_markdown
    clean = sanitize_blind_review_preserving_paths(pack.rendered_markdown, kind="pack", paths=pack.included_files)
    assert clean.count("#### `codex.md`") == 1 and "#### `[REDACTED_AUTHOR].md`" in clean
    outline, partial = cp._format_file_body(rel, body, 1, [{"file": rel, "signature": "```"}])
    assert partial and outline.endswith("````md\n```\n````")


def test_rollout_key_preview_and_utf8_tail_validation(tmp_path):
    raw = b"x" * (512 * 1024 - 1) + "雪".encode()
    file = tmp_path / "large.txt"
    file.write_bytes(raw + b"tail")
    brief = TaskBrief(goal="inspect", files=["large.txt"])
    opts = dict(max_chars=600000, cache_dir=tmp_path / "packs", base_commit="same", assume_clean=True)
    pack = build(tmp_path, brief, **opts)
    delivery, = pack.deliveries
    assert pack.truncated and delivery.representation == "ranges" and delivery.reason == "bytes>524288"
    assert "雪" in pack.rendered_markdown and "tail" not in pack.rendered_markdown
    assert delivery.content_sha256 == hashlib.sha256(raw + b"tail").hexdigest()
    assert build(tmp_path, brief, **opts).cache_hit
    file.write_bytes(raw + b"next")
    second = build(tmp_path, brief, **opts)
    assert second.pack_id != pack.pack_id and second.rendered_markdown == pack.rendered_markdown
    file.write_bytes(raw + b"\xff")
    assert build(tmp_path, brief, **opts).deliveries[0].representation == "unavailable"


def test_cache_inputs_and_optional_baseline(tmp_path):
    (tmp_path / "a.txt").write_bytes("雪\n".encode())
    brief = TaskBrief(goal="inspect", files=["a.txt"])
    cache = tmp_path / "packs"
    pack = build(tmp_path, brief, cache_dir=cache)
    size = len(pack.rendered_markdown.encode())
    for extra in (dict(max_lines_per_file=5), dict(base_commit="new"), dict(allowed_paths=["a.txt"])):
        assert build(tmp_path, brief, **extra).pack_id != pack.pack_id
    for field, value in (("access", "write"), ("network_policy", "offline"), ("write_scope", ["a.txt"])):
        assert build(tmp_path, brief.model_copy(update={field: value})).pack_id != pack.pack_id
    changed = brief.model_copy(update={"goal": "edit", "background": "notes", "role": "design"})
    shared = build(tmp_path, changed, max_utf8_bytes=size, cache_dir=cache)
    assert shared.cache_hit and shared.pack_id == pack.pack_id
    short = build(tmp_path, brief, max_utf8_bytes=size - 1, cache_dir=cache)
    assert short.truncated and not short.cache_hit and not short.rendered_markdown and not short.delivered_manifest
    assert build(tmp_path, brief, max_utf8_bytes=size - 1, cache_dir=cache).cache_hit
    for field, value in (("goal", "edit"), ("background", "notes"), ("role", "design")):
        other = build(tmp_path, brief.model_copy(update={field: value}), max_utf8_bytes=size - 1)
        assert other.pack_id != short.pack_id
    baseline = {"unit": {"passed": False}}
    complete = build(tmp_path, brief, baseline_map=baseline, cache_dir=cache)
    fit = build(tmp_path, brief, max_utf8_bytes=size, baseline_map=baseline, cache_dir=cache)
    assert not fit.truncated and fit.rendered_markdown == pack.rendered_markdown
    assert fit.pack_id != complete.pack_id and not fit.cache_hit
    assert fit.delivered_manifest[0].ref == f"{fit.pack_id}:a.txt"
    assert build(tmp_path, changed, baseline_map=baseline, cache_dir=cache).pack_id == complete.pack_id


@pytest.mark.parametrize("roles", [("verify_review", "explore"), ("explore", "verify_review")])
def test_full_cache_shared_after_exhaustive_empty_search(tmp_path, paths, roles):
    root = tmp_path / "repo"
    root.mkdir()
    (root / "a.py").write_bytes(b"def first(): pass\ndef second(): pass\n")
    opts = dict(paths=paths, code_index_enabled=True, cache_dir=paths.cache_dir / "packs")
    first = build(root, TaskBrief(role=roles[0], goal="second", files=["a.py"]), **opts)
    other = TaskBrief(role=roles[1], goal="first", background="new", files=["a.py"])
    size = len(first.rendered_markdown.encode())
    shared = build(root, other, max_utf8_bytes=size, **opts)
    assert first.code_index_used and not first.cache_hit and not first.truncated
    assert first.rendered_markdown.index("function first") < first.rendered_markdown.index("function second")
    assert shared.cache_hit and shared.pack_id == first.pack_id
    assert not shared.symbol_callers and not shared.callers_partial
    smaller = build(root, other, max_utf8_bytes=size - 1, **opts)
    assert not smaller.cache_hit and smaller.pack_id != first.pack_id and smaller.truncated


def test_review_cache_cannot_suppress_explore_callers(tmp_path, paths):
    root = tmp_path / "repo"
    root.mkdir()
    (root / "a.py").write_bytes(b"def target(): pass\n")
    (root / "b.py").write_bytes(b"target()\n")
    opts = dict(paths=paths, code_index_enabled=True, cache_dir=paths.cache_dir / "packs")
    review = TaskBrief(role="verify_review", goal="inspect", files=["a.py"])
    explore = TaskBrief(role="explore", goal="inspect", files=["a.py"])
    blind = build(root, review, **opts)
    pack = build(root, explore, **opts)
    assert not blind.symbol_callers and not blind.callers_partial
    assert pack.pack_id != blind.pack_id and not pack.cache_hit
    assert [r["file"] for r in pack.symbol_callers] == ["b.py"]
    assert build(root, explore, **opts).cache_hit
    assert build(root, review, **opts).cache_hit
    for change in (dict(max_utf8_bytes=20_000), dict(max_utf8_bytes=30_000)):
        assert build(root, explore, **change, **opts).pack_id != pack.pack_id
    # Even a correctly named cache entry must respect the caller exclusion.
    poisoned = pack.model_copy(update={"pack_id": blind.pack_id, "delivered_manifest": blind.delivered_manifest})
    (opts["cache_dir"] / f"{blind.pack_id}.json").write_text(poisoned.model_dump_json(), encoding="utf-8")
    restored = build(root, review, **opts)
    assert not restored.cache_hit and not restored.symbol_callers and "blk:callers" not in restored.model_dump_json()


@pytest.mark.parametrize("link", ["directory", "file"])
def test_v5_cache_reparse_exclusion(tmp_path, monkeypatch, link):
    (tmp_path / "a.py").write_bytes(b"def target(): pass\n")
    brief = TaskBrief(goal="inspect", files=["a.py"])
    cache = tmp_path / "packs"
    stored = build(tmp_path, brief, cache_dir=cache)
    unsafe = cache if link == "directory" else cache / f"{stored.pack_id}.json"
    real = cp.is_reparse_or_symlink
    monkeypatch.setattr(cp, "is_reparse_or_symlink", lambda path: path == unsafe or real(path))
    monkeypatch.setattr(cp, "write_text_atomic", lambda *args: pytest.fail("unsafe cache write"))
    fresh = build(tmp_path, brief, cache_dir=cache)
    assert not fresh.cache_hit and fresh.rendered_markdown == stored.rendered_markdown


def test_local_direct_caller_caps_and_optional_omission(tmp_path, paths):
    host, work = tmp_path / "project", tmp_path / "source"
    host.mkdir()
    work.mkdir()
    names = [f"target_{i}" for i in range(7)]
    source = "".join(f"def {name}(): pass\n" for name in names) + "#" + "x" * 1400
    (work / "source.py").write_bytes(source.encode())
    (work / "calls.py").write_bytes("".join(f"{name}()\n" * 25 for name in names).encode())
    brief = TaskBrief(goal="target_6", background="target_4", files=["source.py"])
    opts = dict(project_root=host, paths=paths, code_index_enabled=True)
    pack = build(work, brief, **opts)
    assert pack.code_index_root == str(work.resolve()) and not code_index.repo_index_dir(paths, host).exists()
    assert len(pack.symbol_callers) == 40 and pack.rendered_markdown.count(" <- ") == 40
    assert pack.callers_partial and not pack.truncated
    assert [c["symbol"] for c in pack.symbol_callers] == ["target_6"] * 20 + ["target_4"] * 20
    without = pack.rendered_markdown.partition("\n\n### Indexed 1-Hop References")[0]
    short = build(work, brief, **opts, max_chars=len(without))
    assert short.rendered_markdown == without and not short.truncated
    assert short.symbol_callers == [] and short.callers_partial
    assert all(b.id != "blk:callers" for b in short.blocks)


@pytest.mark.parametrize("data,options,representation", [
    (b"", {}, "full"),
    (b"x\n" * 120, {}, "full"),
    (b"x\n" * 121, {}, "ranges"),
    (b"x" * (cp._MAX_FILE_BYTES + 1), {"max_chars": 600000}, "ranges"),
    (b"\xff", {}, "unavailable"),
    (b"#" * 400, {"max_chars": 200}, "omitted"),
    (b"def hello(): pass\n#" + b"x" * 400, {"max_chars": 250}, "outline"),
])
def test_v5_delivery_coverage_matrix(tmp_path, data, options, representation):
    (tmp_path / "a.py").write_bytes(data)
    brief = TaskBrief(goal="inspect", files=["a.py"])
    pack = build(tmp_path, brief, **options)
    assert pack.deliveries[0].representation == representation
    assert pack.truncated is (representation != "full")
    assert not pack.mandatory_overflow and not pack.callers_partial
    assert all(m.ref.startswith(pack.pack_id + ":a.py") for m in pack.delivered_manifest)


def test_runner_goal_rejects_header_noise(pytestconfig):
    rel = "src/oh_bros/runner.py"
    goal = ("Inspect _publish_pack_query_auth and record_acp_round_usage_v2 in src/oh_bros/runner.py, "
            "and ACPTransportKey in src/oh_bros/execution/acp_bridge.py.")
    root = pytestconfig.rootpath
    pack = build(root, TaskBrief(goal=goal, files=[rel]))
    names = {"_publish_pack_query_auth", "record_acp_round_usage_v2"}
    tree = ast.parse((root / rel).read_text(encoding="utf-8"))
    targets = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in names]
    assert {node.name for node in targets} == names
    required = {n for node in targets for n in range(node.lineno, node.end_lineno + 1)}
    delivered = {n for m in pack.delivered_manifest for n in range(m.start_line, m.end_line + 1)}
    assert required <= delivered and len(delivered) <= 120


@pytest.mark.parametrize("hint", ["pkg/noise_id.py:42", r"pkg\noise_id.py", "noise_id.py::targetSymbol"])
def test_fallback_skips_prose_paths_and_prefers_calls(tmp_path, hint):
    source = ("# Inspect Output Check Verify noise_id\nfrom lib import targetSymbol\n" + "#\n" * 60
              + "targetSymbol()\n" + "#\n" * 80)
    (tmp_path / "a.py").write_bytes(source.encode())
    brief = TaskBrief(goal=f"Inspect Output Check Verify {hint} targetSymbol", files=["a.py"])
    pack = build(tmp_path, brief, max_lines_per_file=10)
    assert [(m.start_line, m.end_line) for m in pack.delivered_manifest] == [(63, 72)]


@pytest.mark.parametrize("count,partial", [(20, False), (21, True)])
def test_exact_caller_caps_and_seed_clipping(tmp_path, paths, count, partial):
    root = tmp_path / "repo"
    root.mkdir()
    opts = dict(paths=paths, code_index_enabled=True)
    brief = TaskBrief(goal="trace target", files=["a.py"])
    (root / "a.py").write_bytes(b"def target(): pass\n")
    (root / "calls.py").write_bytes(b"target()\n" * count)
    pack = build(root, brief, **opts)
    assert len(pack.symbol_callers) == 20 and pack.callers_partial is partial
    (root / "a.py").write_bytes("".join(f"def f_{i}(): pass\n" for i in range(count)).encode())
    clipped = build(root, brief, **opts)
    assert not clipped.symbol_callers and clipped.callers_partial is partial


def test_generic_range_prioritizes_goal_before_earlier_declarations(tmp_path):
    source = "export function early() {}\n" + "//\n" * 100 + "export function focus() {\n  return 42;\n}\n" + "//\n" * 20
    (tmp_path / "lib.ts").write_bytes(source.encode())
    pack = build(tmp_path, TaskBrief(goal="inspect focus", files=["lib.ts"]), max_lines_per_file=10)
    assert "return 42;" in pack.rendered_markdown and "function early()" not in pack.rendered_markdown
    assert sum(m.end_line - m.start_line + 1 for m in pack.delivered_manifest) <= 10


@pytest.fixture
def pair(tmp_path, monkeypatch):
    """A disposable two-revision Git fixture with a host edit and a case-only change in the other revision."""
    root, work = tmp_path / "host", tmp_path / "work"
    root.mkdir()
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")

    def git(*args, data=None):
        subprocess.run(["git", *args], cwd=root, check=True, input=data)

    git("init", "-b", "main")
    revision = "committer Fixture <fixture@example.com> 1700000000 +0000\ndata 4\ntest\n"

    def entry(path, content):
        return f"M 100644 inline {path}\ndata {len(content)}\n{content}\n"

    common = entry(".gitignore", "generated.py\n") + entry("api.py", "def api_func(): pass\n")
    stream = ("commit refs/heads/main\nmark :1\n" + revision + common + entry("use.py", "api_func()\n")
              + entry("old.py", "api_func()\n") + "\ncommit refs/heads/next\n" + revision
              + "from :1\ndeleteall\n" + common + entry("Use.py", "api_func()\n") + "\ndone\n")
    git("fast-import", "--quiet", data=stream.encode())
    git("read-tree", "-m", "-u", "HEAD")
    git("worktree", "add", "--detach", "../work", "main")
    (root / "api.py").write_bytes(b"def host_only(): pass\n")
    (root / "dirty.py").write_bytes(b"api_func()\n")
    return root, work


def test_host_and_linked_clean_dirty_and_ignored(pair, paths, monkeypatch):
    root, work = pair
    opts = dict(paths=paths, code_index_enabled=True, project_root=root, cache_dir=paths.cache_dir / "packs")
    brief = TaskBrief(goal="trace api_func", files=["api.py", "generated.py"])
    host = build(root, brief, **opts)
    assert host.code_index_used and host.code_index_root == str(root.resolve()) and host.code_index_tree_key
    assert "host_only" in host.rendered_markdown
    assert cp._resolve_index_workspace_mode(work, root) == "linked_worktree"
    monkeypatch.setattr(index_source, "sync_code_index", lambda *a, **kw: pytest.fail("donor write"))
    (work / "generated.py").write_bytes(b"def first(): pass\n")
    clean = build(work, brief, **opts, assume_clean=True)
    assert clean.code_index_used and clean.code_index_tree_key == host.code_index_tree_key
    assert clean.code_index_generation == host.code_index_generation and clean.code_index_root == host.code_index_root
    assert {s["name"] for s in clean.symbol_definitions} == {"api_func", "first"}
    assert {c["file"] for c in clean.symbol_callers} == {"use.py", "old.py"}
    assert build(work, brief, **opts).cache_hit
    (work / "generated.py").write_bytes(b"def other(): pass\n")
    assert build(work, brief, **opts).pack_id != clean.pack_id
    (work / "use.py").write_bytes(b"# removed call\n")
    (work / "fresh.py").write_bytes(b"api_func()\n")
    modified = build(work, brief, **opts)
    assert {c["file"] for c in modified.symbol_callers} == {"fresh.py", "old.py"}
    assert not code_index.repo_index_dir(paths, work).exists()


def test_donor_seed_changed_head_and_alias_precedence(pair, paths, monkeypatch):
    root, work = pair
    next_tree = work.parent / "other"
    subprocess.run(["git", "worktree", "add", "--detach", "../other", "next"], cwd=root, check=True)
    brief = TaskBrief(goal="trace api_func", files=["api.py"])
    opts = dict(paths=paths, code_index_enabled=True, project_root=root)
    pack = build(next_tree, brief, **opts)
    assert pack.code_index_used and [c["file"] for c in pack.symbol_callers] == ["Use.py"]
    if sys.platform == "win32":
        monkeypatch.setattr(index_source, "_git_status", lambda root: ({"USE.py"}, {"Use.py"}, {"USE.py", "Use.py"}))
        changed = build(next_tree, brief, **opts)
        assert [c["file"] for c in changed.symbol_callers] == ["USE.py"]


def test_unreadable_worktree_file_masks_cached_outline_and_references(pair, paths, monkeypatch):
    root, work = pair
    opts = dict(paths=paths, code_index_enabled=True, project_root=root, cache_dir=paths.cache_dir / "packs")
    brief = TaskBrief(goal="trace api_func", files=["api.py", "use.py"])
    first = build(work, brief, **opts)
    assert "use.py" in {c["file"] for c in first.symbol_callers}
    monkeypatch.setattr(index_source, "sync_code_index", lambda *a, **kw: pytest.fail("donor write"))
    # Link count changes are invisible to Git status. A new observation must invalidate the cached pack.
    os.link(work / "use.py", work.parent / "alias.py")
    second = build(work, brief, **opts)
    assert second.pack_id != first.pack_id and second.code_index_used
    assert second.deliveries[1].representation == "unavailable" and not second.deliveries[1].content_sha256
    assert "use.py" not in second.rendered_markdown
    assert [c["file"] for c in second.symbol_callers] == ["old.py"]


def test_linked_worktree_donor_survives_syntax_error_partial_refs(pair, paths, monkeypatch):
    root, work = pair
    (root / "broken.py").write_bytes(b"def incomplete(\n")
    sync = index_source.sync_code_index(root, paths=paths)
    assert sync.source_coverage == "complete" and sync.coverage == "partial"
    assert not sync.negative_result_authoritative
    monkeypatch.setattr(index_source, "sync_code_index", lambda *a, **kw: pytest.fail("donor write"))
    opts = dict(paths=paths, code_index_enabled=True, project_root=root, cache_dir=paths.cache_dir / "packs")
    brief = TaskBrief(goal="trace api_func", files=["api.py"])
    first = build(work, brief, **opts)
    assert first.code_index_used and first.code_index_generation == sync.generation and first.callers_partial
    assert {row["file"] for row in first.symbol_callers} == {"old.py", "use.py"}
    assert build(work, brief, **opts).cache_hit
    review = build(work, TaskBrief(goal="trace", files=["api.py"], role="verify_review"), **opts)
    assert not review.callers_partial and not review.symbol_callers


def test_uncached_partial_donor_and_query_failure(pair, paths, monkeypatch):
    root, work = pair
    brief = TaskBrief(goal="inspect", files=["api.py"])
    opts = dict(paths=paths, code_index_enabled=True, project_root=root, cache_dir=paths.cache_dir / "packs")
    assert build(work, brief, **opts).code_index_used
    pin = code_index.open_pinned_sealed_snapshot

    @contextmanager
    def incomplete(*args):
        with pin(*args) as snapshot:
            snapshot[1].source_coverage = "partial"
            yield snapshot

    with monkeypatch.context() as patch:
        patch.setattr(code_index, "open_pinned_sealed_snapshot", incomplete)
        for _ in range(2):
            fallback = build(work, brief, **opts)
            assert not fallback.code_index_used and not fallback.cache_hit and fallback.callers_partial
            assert "def api_func" in fallback.rendered_markdown

    def fail(*args, **kwargs):
        raise sqlite3.OperationalError("unavailable")

    monkeypatch.setattr(code_index, "query_pinned_connection", fail)
    for _ in range(2):
        fallback = build(work, brief, **opts, max_chars=5000)
        assert not fallback.cache_hit and not fallback.code_index_used
        assert [s["name"] for s in fallback.symbol_definitions] == ["api_func"]
