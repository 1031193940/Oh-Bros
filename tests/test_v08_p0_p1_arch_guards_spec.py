"""Freeze the P0 public surface and ratchet the physical import graph after F5 slice 1."""

from __future__ import annotations

import argparse
import asyncio
import ast
import subprocess
import sys
from functools import cache
from importlib.util import resolve_name
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
RANK = "EBGTXVIKQDRWASC"
LAYERS = {
    "E": "mcp_server cli hooks_cmd setup_cmd ui assets.plugin.hook_shim",
    "B": "bench",
    "G": "runtime workspace.feature_partitioner",
    "T": "storage.mission_view audit task_ops",
    "X": "runner execution",
    "V": "native_verify",
    "I": "workspace.integrator",
    "K": "routing",
    "Q": "quality",
    "D": "discovery",
    "R": "routing.ratchet",
    "W": "workspace",
    "A": "adapters",
    "S": "storage",
    "C": "contracts ports check_rules bench_suites paths recursion_guard host_family",
}


def _layer(module: str) -> str:
    if module == "oh_bros":
        return "C"
    name = module.removeprefix("oh_bros.")
    while name:
        for layer, modules in LAYERS.items():
            if name in modules.split():
                return layer
        name = name.rpartition(".")[0]
    raise AssertionError(f"Assign {module} to a target layer")


def _imports(tree: ast.AST, package: str, modules: set[str]) -> set[str]:
    result: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            result.update(alias.name for alias in node.names if alias.name in modules)
        elif isinstance(node, ast.ImportFrom):
            base = resolve_name("." * node.level + (node.module or ""), package)
            if base in modules:
                result.add(base)
            result.update(f"{base}.{alias.name}" for alias in node.names if f"{base}.{alias.name}" in modules)
    return result


@cache
def _graph() -> dict[str, set[str]]:
    sources = {}
    for path in (SRC / "oh_bros").rglob("*.py"):
        parts = path.relative_to(SRC).with_suffix("").parts
        is_package = parts[-1] == "__init__"
        name = ".".join(parts[:-1] if is_package else parts)
        sources[name] = (path, name if is_package else name.rpartition(".")[0])
    modules = set(sources)
    return {
        name: _imports(ast.parse(path.read_text(encoding="utf-8"), filename=str(path)), package, modules)
        for name, (path, package) in sources.items()
    }


def _components(graph: dict[str, set[str]]) -> set[frozenset[str]]:
    """Two modules belong to the same SCC exactly when each can reach the other."""
    reachable = {}
    for start in graph:
        seen = {start}
        stack = [start]
        while stack:
            fresh = graph[stack.pop()] - seen
            stack.extend(fresh)
            seen.update(fresh)
        reachable[start] = seen
    return {
        frozenset(node for node in descendants if start in reachable[node])
        for start, descendants in reachable.items()
    }


def test_scanner_resolves_relative_absolute_and_local_submodule_imports() -> None:
    modules = {"pkg", "pkg.outer", "pkg.outer.a", "pkg.outer.b", "pkg.other"}
    tree = ast.parse("import pkg.outer.a as a\ndef lazy():\n from . import b\n from ..other import thing\n")
    assert _imports(tree, "pkg.outer", modules) == {"pkg.outer", "pkg.outer.a", "pkg.outer.b", "pkg.other"}


def _upward_edges() -> set[tuple[str, str]]:
    graph = _graph()
    layers = {name: _layer(name) for name in graph}
    return {
        (source.removeprefix("oh_bros."), target.removeprefix("oh_bros."))
        for source, targets in graph.items() for target in targets
        if RANK.index(layers[source]) > RANK.index(layers[target])
    }

# Remaining reverse imports, recorded as physical module pairs, never whole-layer exceptions.
# P3 removes the adapter/discovery/snapshot edges.
# P4 removes the review -> lanes edge. The independent UI/MCP cycle is due in P6.
REMAINING_UPWARD = {
    "adapters.codex": {"execution.sandbox_policy"},
    "adapters.cursor_agent": {"discovery.locators", "execution.sandbox_policy", "workspace.hydrate"},
    "adapters.deepseek_harness": {
        "discovery.engine", "discovery.locators", "execution.sandbox_policy", "workspace.hydrate",
    },
    "adapters.generic_cli": {"routing.policy"},
    "adapters.kimi_code": {"execution.sandbox_policy"},
    "adapters.omp": {"execution.sandbox_policy"},
    "discovery.engine": {
        "execution.process_tree", "execution.sandbox_policy", "execution.watchdog", "routing.circuit_breaker",
    },
    "native_verify": {"runner"},
    "quality.baseline": {"execution.process_tree"},
    "quality.blind_review": {"workspace.integrator"},
    "quality.handoff": {"workspace.integrator"},
    "quality.review_orchestrator": {"routing.lanes"},
    "quality.review_replay": {"native_verify", "workspace.integrator"},
    "routing.circuit_breaker": {"execution.sandbox_policy"},
    "routing.router": {"execution.sandbox_policy"},
}

# P0 SCC-2 (ledger/baseline/verifier/ratchet) and SCC-5 (cli/bench) have no exceptions.
# P0 SCC-1 split in two when the runner projection and checkpoint reader moved.
# Keep the halves independent. SCC-3 and SCC-4 retain their original ceilings.
REMAINING_COMPONENTS = (
    {"mcp_server", "ui.app_tools", "ui.service"},
    {"native_verify", "quality.review_replay", "runner"},
    {"adapters.deepseek_harness", "adapters.registry", "discovery.engine"},
    {"quality.blind_review", "quality.review_orchestrator", "workspace.integrator"},
)


def test_upward_edges_only_shrink() -> None:
    allowed = {(source, target) for source, targets in REMAINING_UPWARD.items() for target in targets}
    assert not (unexpected := _upward_edges() - allowed), sorted(unexpected)


def test_p1_edges_are_clear() -> None:
    cleared = {"SW", "XE", "BE", "XT", "SG", "SQ", "SK", "SA"}
    graph = _graph()
    assert not {
        (source, target) for source, targets in graph.items() for target in targets
        if _layer(source) + _layer(target) in cleared
    }
    assert "oh_bros.runtime" not in graph["oh_bros.storage.mission_view"]


def test_physical_cycles_only_shrink() -> None:
    for component in _components(_graph()):
        if len(component) > 1:
            members = {name.removeprefix("oh_bros.") for name in component}
            assert any(members <= ceiling for ceiling in REMAINING_COMPONENTS), sorted(members)


@pytest.mark.parametrize(("module", "forbidden"), [
    ("task_ops", ("runtime", "mcp_server", "cli", "ui.service", "hooks_cmd", "setup_cmd")),
    ("storage.sqlite_ledger", ("quality.verifier", "ui.service", "ui.live_state", "mcp_server", "cli")),
    ("bench", ("cli", "hooks_cmd", "mcp_server", "ui.live_state")),
    ("runner", ("ui.live_state", "ui.service", "mcp_server", "storage.mission_view")),
])
def test_cold_start_isolation(module: str, forbidden: tuple[str, ...]) -> None:
    script = (
        f"import sys; import oh_bros.{module}\n"
        f"unexpected = [n for n in {forbidden!r} if 'oh_bros.' + n in sys.modules]\n"
        "assert not unexpected, unexpected"
    )
    subprocess.run([sys.executable, "-c", script], check=True, cwd=ROOT, timeout=120)


def test_public_surface_baseline() -> None:
    from oh_bros.cli import build_parser
    from oh_bros.contracts import DecisionKind, TaskState
    from oh_bros.mcp_server import mcp
    from oh_bros.setup_cmd import PLUGIN_SKILL_NAMES
    from oh_bros.ui.app_tools import UI_TOOL_NAMES

    assert {state.value for state in TaskState} == set(
        "prepared queued running succeeded failed interrupted cancelled accepted needs_decision findings_logged superseded".split()
    )
    assert {kind.value for kind in DecisionKind} == set("accept continue reroute cancel acknowledge_findings supersede".split())
    subcommands, = (a for a in build_parser()._actions if isinstance(a, argparse._SubParsersAction))
    assert set(subcommands.choices) == set(
        "setup doctor discover exec status run resume audit apply rollback calibrate hook clean bench uninstall".split()
    )
    tools = asyncio.run(mcp.list_tools())
    app_only = {t.name for t in tools if ((t.meta or {}).get("ui") or {}).get("visibility") == ["app"]}
    dashboard = {t.name for t in tools if ((t.meta or {}).get("ui") or {}).get("resourceUri")}
    assert dashboard == {"oh_bros_dashboard"}
    assert app_only == set(UI_TOOL_NAMES) == {
        "oh_bros_ui_" + suffix for suffix in
        "snapshot task_detail task_decide run_action agent_action config_get config_preview config_save".split()
    }
    assert {t.name for t in tools} - dashboard - app_only == {
        "oh_bros_" + suffix for suffix in "discover prepare prepare_dag status decide artifact report_submit native_ack".split()
    }
    assert set(PLUGIN_SKILL_NAMES) == {"bros-" + n for n in "orchestrate review why how arena interrogate".split()}

def test_storage_checkpoint_validates_before_returning_a_projection(tmp_path: Path) -> None:
    from oh_bros.storage.checkpoint import load_runtime_checkpoint_readonly

    file = tmp_path / "runtime_state.json"
    assert load_runtime_checkpoint_readonly(tmp_path) is None
    for raw in (b"[]", b'{"progress": Infinity}', b"\\xff"):
        file.write_bytes(raw)
        assert load_runtime_checkpoint_readonly(tmp_path) is None
        assert file.read_bytes() == raw
    file.write_bytes(b'{"progress": 0.5}')
    assert load_runtime_checkpoint_readonly(tmp_path) == {"progress": 0.5}


def test_standalone_runner_refreshes_mission_without_importing_projection(tmp_path: Path) -> None:
    script = """
from pathlib import Path
import sys
from oh_bros import ports, runner
from oh_bros.contracts import ProjectContract, TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
paths = resolve_paths()
ledger = Ledger(paths.db_path)
task, _ = ledger.prepare_task(run_id='port-test', request_id='fixture', project_root=str(Path.cwd()),
                             brief=TaskBrief(goal='Inspect refresh'), agent_id='codex', family='openai',
                             model=None, effort=None)
run = ledger.get_run('port-test')
run_dir = paths.runs_dir / 'port-test'
assert ports.refresh_mission_view is None
runner._refresh_run_mission(ledger, paths, run_dir, run, Path.cwd(), ProjectContract())
assert task['task_id'] in (run_dir / 'MISSION.md').read_text(encoding='utf-8')
assert 'oh_bros.storage.mission_view' not in sys.modules
"""
    subprocess.run([sys.executable, "-c", script], check=True, cwd=tmp_path, timeout=120)
