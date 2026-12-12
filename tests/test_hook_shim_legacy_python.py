"""Legacy Python (3.8/3.9) parse, import, and runtime-safety contract for hook_shim.py."""

from __future__ import annotations

import ast
import json
import os
import runpy
import shutil
import subprocess
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SHIM = ROOT / "src/oh_bros/assets/plugin/hook_shim.py"
_PEP585_BUILTINS = frozenset({"tuple", "list", "dict", "set", "frozenset", "type"})
_PEP585_STDLIB_MODULES = frozenset({"collections", "re", "contextlib", "queue", "weakref"})
_PY39_PLUS_STR_METHODS = frozenset({"removeprefix", "removesuffix"})


def _has_future_annotations(tree: ast.Module) -> bool:
    for node in tree.body:
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
            continue
        if isinstance(node, ast.ImportFrom) and node.module == "__future__":
            if any(alias.name == "annotations" for alias in node.names):
                return True
            continue
        break
    return False


def _iter_annotation_nodes(tree: ast.AST) -> list[tuple[int, str, ast.expr]]:
    found: list[tuple[int, str, ast.expr]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.AnnAssign):
            found.append((node.lineno, "variable annotation", node.annotation))
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if node.returns is not None:
                found.append((node.returns.lineno, f"return annotation on {node.name}", node.returns))
            args = [*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs]
            args.extend(a for a in (node.args.vararg, node.args.kwarg) if a is not None)
            found.extend(
                (a.annotation.lineno, f"parameter '{a.arg}' on {node.name}", a.annotation)
                for a in args if a.annotation is not None
            )
    return found


def _is_pep585_generic_subscript(node: ast.Subscript) -> bool:
    base = node.value
    if isinstance(base, ast.Name):
        return base.id in _PEP585_BUILTINS
    if isinstance(base, ast.Attribute):
        root: ast.expr = base.value
        while isinstance(root, ast.Attribute):
            root = root.value
        return isinstance(root, ast.Name) and root.id in _PEP585_STDLIB_MODULES
    return False


def _scan_pep604_585_annotations(tree: ast.Module) -> list[str]:
    if _has_future_annotations(tree):
        return []
    hazards: list[str] = []
    for lineno, label, annotation in _iter_annotation_nodes(tree):
        for sub in ast.walk(annotation):
            if isinstance(sub, ast.BinOp) and isinstance(sub.op, ast.BitOr):
                hazards.append(f"line {lineno}: PEP 604 union `|` in {label}")
            elif isinstance(sub, ast.Subscript) and _is_pep585_generic_subscript(sub):
                hazards.append(f"line {lineno}: PEP 585 generic subscript in {label}")
    return hazards


def _scan_legacy_runtime_hazards(tree: ast.Module) -> list[str]:
    hazards: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            if node.attr in _PY39_PLUS_STR_METHODS:
                hazards.append(f"line {node.lineno}: str.{node.attr} requires Python 3.9+")
            elif isinstance(node.value, ast.Name) and node.value.id == "sys" and node.attr == "orig_argv":
                hazards.append(f"line {node.lineno}: direct sys.orig_argv access requires Python 3.10+")
        elif isinstance(node, ast.Call):
            func = node.func
            if isinstance(func, ast.Name) and func.id in ("isinstance", "issubclass") and len(node.args) >= 2:
                if any(isinstance(sub, ast.BinOp) and isinstance(sub.op, ast.BitOr) for sub in ast.walk(node.args[1])):
                    hazards.append(f"line {node.lineno}: PEP 604 union in {func.id}() requires Python 3.10+")
            if isinstance(func, ast.Name) and func.id == "zip" and any(kw.arg == "strict" for kw in node.keywords):
                hazards.append(f"line {node.lineno}: zip(..., strict=...) requires Python 3.10+")
            if isinstance(func, ast.Attribute) and func.attr == "realpath" and any(kw.arg == "strict" for kw in node.keywords):
                hazards.append(f"line {node.lineno}: os.path.realpath(..., strict=...) requires Python 3.10+")
    return hazards


def _clean_probe_env() -> dict[str, str]:
    return {k: v for k, v in os.environ.items() if k not in ("PYTHONPATH", "PYTHONHOME")}


def _probe_legacy_python(exe: str) -> tuple[str, tuple[int, int]] | None:
    code = "import sys; print(sys.version_info[0]); print(sys.version_info[1]); print(sys.executable)"
    try:
        proc = subprocess.run([exe, "-c", code], env=_clean_probe_env(), capture_output=True, text=True, timeout=5)
    except (OSError, subprocess.SubprocessError):
        return None
    lines = proc.stdout.splitlines() if proc.returncode == 0 else []
    if len(lines) < 3 or not (lines[0].strip().isdigit() and lines[1].strip().isdigit()):
        return None
    version, resolved = (int(lines[0].strip()), int(lines[1].strip())), lines[2].strip()
    return (resolved, version) if version in ((3, 8), (3, 9)) and resolved else None


def _discover_legacy_pythons() -> list[tuple[str, tuple[int, int]]]:
    candidates = [found for name in ("python3.8", "python3.9") if (found := shutil.which(name))]
    if sys.platform == "win32" and (py_launcher := shutil.which("py")):
        env = _clean_probe_env()
        for ver in ("-3.8", "-3.9"):
            try:
                proc = subprocess.run(
                    [py_launcher, ver, "-c", "import sys; print(sys.executable)"],
                    env=env, capture_output=True, text=True, timeout=5,
                )
            except (OSError, subprocess.SubprocessError):
                continue
            if proc.returncode == 0 and proc.stdout.strip():
                candidates.append(proc.stdout.strip())
    seen: set[str] = set()
    discovered: list[tuple[str, tuple[int, int]]] = []
    for candidate in candidates:
        if (probed := _probe_legacy_python(candidate)) is None:
            continue
        key = os.path.normcase(os.path.realpath(probed[0]))
        if key not in seen:
            seen.add(key)
            discovered.append(probed)
    return discovered


def test_hook_shim_parses_with_python_38_grammar() -> None:
    tree = ast.parse(SHIM.read_text(encoding="utf-8"), filename=str(SHIM), feature_version=(3, 8))
    assert isinstance(tree, ast.Module) and tree.body


def test_hook_shim_has_no_legacy_python_annotation_or_runtime_hazards() -> None:
    tree = ast.parse(SHIM.read_text(encoding="utf-8"), filename=str(SHIM), feature_version=(3, 8))
    assert _scan_pep604_585_annotations(tree) == []
    assert _scan_legacy_runtime_hazards(tree) == []


def test_hook_shim_evaluates_no_pep604_or_pep585_runtime_annotations() -> None:
    namespace = runpy.run_path(str(SHIM))
    disallowed = (types.UnionType, types.GenericAlias)
    module_annotations = namespace.get("__annotations__", {})
    assert isinstance(module_annotations, dict) and "_os_builtin" in module_annotations
    for name, ann in module_annotations.items():
        assert not isinstance(ann, disallowed), f"module annotation {name!r} evaluated to {ann!r}"
    checked = 0
    for name, value in namespace.items():
        if isinstance(value, types.FunctionType) and value.__module__ == "<run_path>":
            checked += 1
            for param, ann in value.__annotations__.items():
                assert not isinstance(ann, disallowed), f"{name} annotation {param!r} evaluated to {ann!r}"
    assert checked >= 10


def test_hook_shim_does_not_import_shadowed_future_module(tmp_path: Path) -> None:
    poison = tmp_path / "poison"
    poison.mkdir()
    marker = tmp_path / "poison-future.marker"
    poison_code = f"from pathlib import Path\nPath({str(marker)!r}).write_text('poisoned', encoding='utf-8')\nraise RuntimeError('poisoned __future__ imported')\n"
    _ = (poison / "__future__.py").write_text(poison_code, encoding="utf-8")
    proc = subprocess.run(
        [sys.executable, "-S", str(SHIM), sys.executable, "pre-tool"],
        cwd=tmp_path, env={**os.environ, "PYTHONPATH": str(poison)},
        input=json.dumps({"toolCall": {"name": "run_command", "args": {"CommandLine": "claude -p hi"}}}),
        capture_output=True, text=True, timeout=10,
    )
    assert proc.returncode == 0 and json.loads(proc.stdout)["decision"] == "deny", proc.stderr
    assert not marker.exists()


def test_hook_shim_smoke_imports_and_runs_on_legacy_python_if_available(tmp_path: Path) -> None:
    interpreters = _discover_legacy_pythons()
    if not interpreters:
        pytest.skip("No Python 3.8 or 3.9 interpreter available on this machine")
    env = _clean_probe_env()
    smoke = "import runpy, sys\nns = runpy.run_path(sys.argv[1])\nassert '_boot_safe_sys_path' in ns and ns['_fallback_output']('pre-tool') == {'decision': 'ask'} and ns['_fallback_output']('stop') == {'decision': 'allow'} and ns['_fallback_output']('session-start') == {}\n"
    for python_exe, version in interpreters:
        imp = subprocess.run([python_exe, "-c", smoke, str(SHIM)], cwd=tmp_path, env=env, capture_output=True, text=True, timeout=10)
        assert imp.returncode == 0, f"Python {version} import failed: {imp.stderr}"
        fb = subprocess.run(
            [python_exe, str(SHIM), str(tmp_path / "missing-runtime"), "pre-tool"],
            cwd=tmp_path, env=env, input="{}", capture_output=True, text=True, timeout=10,
        )
        assert fb.returncode == 0 and json.loads(fb.stdout) == {"decision": "ask"}, fb.stderr
        dl = subprocess.run(
            [python_exe, str(SHIM), sys.executable, "pre-tool"], cwd=tmp_path, env=env,
            input=json.dumps({"toolCall": {"name": "run_command", "args": {"CommandLine": "claude -p hi"}}}),
            capture_output=True, text=True, timeout=10,
        )
        assert dl.returncode == 0 and json.loads(dl.stdout)["decision"] == "deny", dl.stderr
