"""Replay import isolation guard (Design Spec v2 Section B5 / F14).

When the host replays acceptance checks against a clean base tree, the imported code must come
from the replay ``exec_cwd`` (and the repository virtualenv for tooling), never from the live
``project_root``.  Editable installs (``.pth`` finders), namespace packages, plain ``sys.path``
entries and preloaded modules can otherwise leak fixed candidate code into a red replay.

This module builds a private guard directory holding a generated ``sitecustomize.py`` that:

* strips forbidden ``sys.path`` entries (anything inside the live project root except the replay
  working copy, the guard directory and the virtualenv carve-out),
* refuses preloaded modules originating from the live project root,
* wraps ``sys.meta_path`` finders (including legacy ``find_module`` finders) so any spec whose
  origin or namespace locations point into the live project root is rejected,
* chains any subsequent ``sitecustomize`` module without ever loading one from a forbidden path,
* writes a host-controlled failure marker and exits with code 97 when isolation is violated or
  the guard cannot be installed, so ``except SystemExit``/``expect_red`` cannot mask it.

The host reads :meth:`ReplayImportGuard.read_violation` to report an inconclusive replay and
calls :meth:`ReplayImportGuard.cleanup` when done.
"""

from __future__ import annotations

import os
import re
import stat
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

from oh_bros.check_rules import (
    _command_basename,
    _is_python_command,
    _strip_ansi,
    _strip_outer_grouping,
    _top_level_segments,
    _tokenize_command_spans,
    _unwrap_shell_command,
)
from oh_bros.workspace import isolation

_GUARD_DIR_PREFIX = "ohbros-replay-guard-"
_FAILURE_MARKER_NAME = ".import_guard_violation"
_LOADED_MARKER_NAME = ".import_guard_loaded"
_MAX_VIOLATION_CHARS = 300
_MAX_COMMAND_DEPTH = 6
_ENV_ASSIGNMENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
_ENV_VALUE_OPTIONS = frozenset({"-u", "--unset", "-C", "--chdir", "-S", "--split-string"})
_PYTHON_BYPASS_FLAGS = frozenset({"I", "E", "S"})
_PYTHON_VALUE_SHORT_OPTIONS = frozenset({"W", "X"})
_RUNNER_NAMES = frozenset({"uv", "poetry", "pipenv"})
# Global options that consume the next argv token. Boolean flags (`--offline`, `-q`, `--frozen`)
# must NOT be listed here or `uv --offline run python -I` would swallow `run`.
_RUNNER_GLOBAL_VALUE_OPTIONS = frozenset(
    {
        "--directory",
        "--project",
        "--python",
        "--config-file",
        "--cache-dir",
        "-C",
        "--cwd",
        "-p",
        "--with",
        "--with-editable",
        "--with-requirements",
        "--index",
        "--default-index",
        "--index-url",
        "--extra-index-url",
        "--find-links",
        "--keyring-provider",
        "--prefix",
        "--color",
        "--python-preference",
        "--link-mode",
        "--exclude-newer",
        "--allow-insecure-host",
        "--config-setting",
        "--config-settings",
        "--package",
        "--extra",
        "--no-extra",
        "--group",
        "--no-group",
        "--only-group",
        "--resolution",
        "--prerelease",
        "--fork-strategy",
        "--reinstall-package",
        "--upgrade-package",
        "--pypi-mirror",
        "--python-downloads",
    }
)
# Value-taking `uv run` / `poetry run` / `pipenv run` flags. Boolean flags (`--frozen`, `--offline`,
# `--managed-python`, `--isolated`, `-q`, `-v`, ...) must stay OUT of this set.
_RUNNER_RUN_VALUE_OPTIONS = frozenset(
    {
        "--cache-dir",
        "--config-file",
        "--color",
        "--index-url",
        "--extra-index-url",
        "--default-index",
        "--find-links",
        "--link-mode",
        "--python-preference",
        "-w",
        "-C",
        "--with",
        "--with-editable",
        "--with-requirements",
        "--python",
        "-p",
        "--directory",
        "--project",
        "--package",
        "--extra",
        "--group",
        "--only-group",
        "--no-extra",
        "--no-group",
        "--index",
        "--keyring-provider",
        "--exclude-newer",
        "--allow-insecure-host",
        "--config-setting",
        "--config-settings",
        "--resolution",
        "--prerelease",
        "--fork-strategy",
        "--reinstall-package",
        "--upgrade-package",
        "--pypi-mirror",
        "--python-downloads",
        "--env-file",
    }
)
_PYTHON_CLI_NAMES = frozenset(
    {
        "pytest",
        "py.test",
        "python",
        "python3",
        "py",
        "mypy",
        "unittest",
        "tox",
        "nox",
        "flake8",
        "coverage",
    }
)
_PYTHONPATH_BYPASS_REASON = (
    "command clears or overrides PYTHONPATH, bypassing the replay import guard"
)
_PS_PYTHONPATH_ASSIGN_RE = re.compile(r"(?i)^\$env:pythonpath=")
_PS_PYTHONPATH_ASSIGN_SEARCH_RE = re.compile(r"(?i)\$env:pythonpath\s*=")
_PS_PYTHONPATH_ITEM_RE = re.compile(r"(?i)^env:\\?pythonpath$")

_SITECUSTOMIZE_TEMPLATE = r'''"""Host-generated oh-bros replay import isolation guard (sitecustomize)."""
import os
import sys

_RAW_PROJECT_ROOT = __OHBROS_PROJECT_ROOT__
_RAW_EXEC_CWD = __OHBROS_EXEC_CWD__
_RAW_VENV_ROOT = __OHBROS_VENV_ROOT__
_RAW_GUARD_DIR = __OHBROS_GUARD_DIR__
_RAW_FAILURE_MARKER = __OHBROS_FAILURE_MARKER__
_RAW_LOADED_MARKER = __OHBROS_LOADED_MARKER__
_MAX_FAILURE_CHARS = 300
_SENTINEL_ORIGINS = ("built-in", "frozen", "namespace")


def _norm(path):
    return os.path.normcase(os.path.realpath(os.path.abspath(path)))


PROJECT_ROOT = _norm(_RAW_PROJECT_ROOT)
EXEC_CWD = _norm(_RAW_EXEC_CWD)
VENV_ROOT = _norm(_RAW_VENV_ROOT) if _RAW_VENV_ROOT is not None else None
GUARD_DIR = _norm(_RAW_GUARD_DIR)
FAILURE_MARKER = _norm(_RAW_FAILURE_MARKER)
LOADED_MARKER = _norm(_RAW_LOADED_MARKER)


def _is_within(child, parent):
    try:
        return os.path.commonpath([child, parent]) == parent
    except ValueError:
        return False


def _is_forbidden(path_str):
    if not isinstance(path_str, str) or not path_str:
        return False
    try:
        normalized = _norm(path_str)
    except (OSError, ValueError):
        return False
    if not _is_within(normalized, PROJECT_ROOT):
        return False
    if _is_within(normalized, EXEC_CWD):
        return False
    if _is_within(normalized, GUARD_DIR):
        return False
    if VENV_ROOT is not None and _is_within(normalized, VENV_ROOT):
        return False
    return True


def _fail(reason):
    text = str(reason)[:_MAX_FAILURE_CHARS]
    try:
        temporary = FAILURE_MARKER + ".tmp"
        with open(temporary, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.replace(temporary, FAILURE_MARKER)
    except Exception:
        try:
            with open(FAILURE_MARKER, "w", encoding="utf-8") as handle:
                handle.write(text)
        except Exception:
            pass
    try:
        sys.stderr.write("oh-bros replay import guard: " + text + "\n")
        sys.stderr.flush()
    except Exception:
        pass
    os._exit(97)


def _iter_string_entries(value):
    if value is None:
        return
    if isinstance(value, str):
        yield value
        return
    try:
        items = list(value)
    except TypeError:
        return
    for item in items:
        if isinstance(item, str):
            yield item


def _module_paths(module):
    paths = []
    origin = getattr(module, "__file__", None)
    if isinstance(origin, str):
        paths.append(origin)
    spec = getattr(module, "__spec__", None)
    if spec is not None:
        spec_origin = getattr(spec, "origin", None)
        if isinstance(spec_origin, str) and spec_origin not in _SENTINEL_ORIGINS:
            paths.append(spec_origin)
        paths.extend(_iter_string_entries(getattr(spec, "submodule_search_locations", None)))
    paths.extend(_iter_string_entries(getattr(module, "__path__", None)))
    return paths


def _check_preloaded_modules():
    for name, module in list(sys.modules.items()):
        if module is None:
            continue
        for path in _module_paths(module):
            if _is_forbidden(path):
                _fail("preloaded module from live project_root: " + str(name))


def _filter_sys_path():
    cwd = os.getcwd()
    kept = []
    for entry in list(sys.path):
        if isinstance(entry, str) and _is_forbidden(entry or cwd):
            continue
        kept.append(entry)
    sys.path[:] = kept


def _sanitize_spec(spec, fullname, via_legacy=False):
    if spec is None:
        return None
    origin = getattr(spec, "origin", None)
    if isinstance(origin, str) and origin not in _SENTINEL_ORIGINS and _is_forbidden(origin):
        return None
    locations_attr = getattr(spec, "submodule_search_locations", None)
    if locations_attr is not None:
        if isinstance(locations_attr, str):
            return None
        try:
            locations = list(locations_attr)
        except TypeError:
            if via_legacy:
                return None
            return spec
        safe_locations = []
        for location in locations:
            if isinstance(location, str):
                if _is_forbidden(location):
                    continue
                safe_locations.append(location)
            elif via_legacy:
                return None
        if locations and not safe_locations:
            return None
        if len(safe_locations) != len(locations):
            try:
                spec.submodule_search_locations = safe_locations
            except Exception:
                return None
    if via_legacy:
        if not isinstance(origin, str):
            return None
        if origin not in _SENTINEL_ORIGINS and not os.path.isabs(origin):
            return None
    return spec


class _GuardedMetaFinder:
    def __init__(self, inner):
        self._inner = inner
        self._ohbros_import_guard_wrapper = True

    def __getattr__(self, name):
        return getattr(self._inner, name)

    def find_spec(self, fullname, path=None, target=None):
        inner = self._inner
        find_spec = getattr(inner, "find_spec", None)
        if callable(find_spec):
            return _sanitize_spec(find_spec(fullname, path, target), fullname, False)
        find_module = getattr(inner, "find_module", None)
        if not callable(find_module):
            return None
        loader = find_module(fullname, path)
        if loader is None:
            return None
        import importlib.util
        try:
            spec = importlib.util.spec_from_loader(fullname, loader)
        except Exception:
            return None
        return _sanitize_spec(spec, fullname, True)

    def find_module(self, fullname, path=None):
        find_module = getattr(self._inner, "find_module", None)
        if not callable(find_module):
            return None
        loader = find_module(fullname, path)
        if loader is None:
            return None
        import importlib.util
        try:
            spec = importlib.util.spec_from_loader(fullname, loader)
        except Exception:
            return None
        if _sanitize_spec(spec, fullname, True) is None:
            return None
        return loader


def _install_meta_path_guard():
    import importlib.machinery
    meta_path = sys.meta_path
    if not isinstance(meta_path, list):
        meta_path = list(meta_path)
        sys.meta_path = meta_path
    wrapped = []
    for finder in list(meta_path):
        if finder is importlib.machinery.BuiltinImporter or finder is importlib.machinery.FrozenImporter:
            wrapped.append(finder)
        elif isinstance(finder, _GuardedMetaFinder) or getattr(finder, "_ohbros_import_guard_wrapper", False):
            wrapped.append(finder)
        elif callable(getattr(finder, "find_spec", None)) or callable(getattr(finder, "find_module", None)):
            wrapped.append(_GuardedMetaFinder(finder))
        else:
            wrapped.append(finder)
    meta_path[:] = wrapped


def _chain_sitecustomize():
    import importlib.machinery
    import importlib.util
    cwd = os.getcwd()
    search_path = []
    for entry in list(sys.path):
        if isinstance(entry, str):
            candidate = entry or cwd
            try:
                normalized = _norm(candidate)
            except (OSError, ValueError):
                continue
            if _is_within(normalized, GUARD_DIR):
                continue
            if _is_forbidden(candidate):
                continue
        search_path.append(entry)
    spec = importlib.machinery.PathFinder.find_spec("sitecustomize", search_path)
    if spec is None or spec.loader is None:
        return
    spec = _sanitize_spec(spec, "sitecustomize", False)
    if spec is None or spec.loader is None:
        return
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    sys.modules["sitecustomize"] = module


def _install():
    import importlib.machinery
    import importlib.util
    _filter_sys_path()
    _check_preloaded_modules()
    _install_meta_path_guard()
    _chain_sitecustomize()
    temporary = LOADED_MARKER + ".tmp"
    try:
        with open(temporary, "w", encoding="utf-8") as handle:
            handle.write("ok")
        os.replace(temporary, LOADED_MARKER)
    except Exception:
        try:
            with open(LOADED_MARKER, "w", encoding="utf-8") as handle:
                handle.write("ok")
        except Exception:
            pass


try:
    _install()
except BaseException as exc:
    if isinstance(exc, SystemExit):
        raise
    _fail("import guard init failed: " + type(exc).__name__)
'''


def _absolute_real_path(path: str | os.PathLike[str]) -> str:
    return os.path.realpath(os.path.abspath(os.fspath(path)))


def _normalized_path(path: str | os.PathLike[str]) -> str:
    return os.path.normcase(_absolute_real_path(path))


def _is_within_normalized(child: str, parent: str) -> bool:
    try:
        return os.path.commonpath([child, parent]) == parent
    except ValueError:
        return False


def _choose_guard_parent(project_root: str, exec_cwd: str, base_dir: Path | None) -> str:
    root_normalized = _normalized_path(project_root)
    exec_normalized = _normalized_path(exec_cwd)
    candidates: list[str] = []
    if base_dir is not None:
        candidates.append(_absolute_real_path(base_dir))
    candidates.append(_absolute_real_path(tempfile.gettempdir()))
    for candidate in candidates:
        normalized = os.path.normcase(candidate)
        if _is_within_normalized(normalized, root_normalized) or _is_within_normalized(normalized, exec_normalized):
            continue
        return candidate
    raise ValueError("no replay import guard temp directory available outside project_root and exec_cwd")


def _render_sitecustomize(
    *,
    project_root: str,
    exec_cwd: str,
    venv_root: str | None,
    guard_dir: str,
    failure_marker: str,
    loaded_marker: str,
) -> str:
    replacements = {
        "__OHBROS_PROJECT_ROOT__": repr(project_root),
        "__OHBROS_EXEC_CWD__": repr(exec_cwd),
        "__OHBROS_VENV_ROOT__": "None" if venv_root is None else repr(venv_root),
        "__OHBROS_GUARD_DIR__": repr(guard_dir),
        "__OHBROS_FAILURE_MARKER__": repr(failure_marker),
        "__OHBROS_LOADED_MARKER__": repr(loaded_marker),
    }
    return re.sub(
        r"__OHBROS_[A-Z_]+__",
        lambda match: replacements[match.group(0)],
        _SITECUSTOMIZE_TEMPLATE,
    )


def _unlink_marker_file(marker: Path) -> None:
    if not marker.is_file():
        return
    try:
        if os.name == "nt":
            marker.chmod(stat.S_IRUSR | stat.S_IWUSR)
        marker.unlink()
    except FileNotFoundError:
        pass


@dataclass(frozen=True)
class ReplayImportGuard:
    """Handle for one generated replay import guard directory."""

    guard_dir: Path
    failure_marker: Path
    loaded_marker: Path = field(default_factory=Path)

    def cleanup(self) -> None:
        """Remove the guard directory and markers safely (idempotent)."""
        try:
            isolation._remove_readonly_copy(self.guard_dir)
        except FileNotFoundError:
            pass
        _unlink_marker_file(self.failure_marker)
        _unlink_marker_file(self.loaded_marker)

    def was_loaded(self) -> bool:
        return self.loaded_marker.is_file()

    def read_violation(self) -> str | None:
        """Return the bounded UTF-8 violation reason written by the guard, if any."""
        if not self.failure_marker.is_file():
            return None
        try:
            raw = self.failure_marker.read_bytes()
        except OSError:
            return "unreadable replay import guard failure marker"
        text = raw.decode("utf-8", errors="replace").strip()
        return text[:_MAX_VIOLATION_CHARS]


def create_replay_import_guard(
    *,
    project_root: Path,
    exec_cwd: Path,
    venv_root: Path | None = None,
    base_dir: Path | None = None,
) -> ReplayImportGuard:
    """Create a fresh private guard directory with a generated ``sitecustomize.py``."""
    resolved_project_root = _absolute_real_path(project_root)
    resolved_exec_cwd = _absolute_real_path(exec_cwd)
    resolved_venv_root = _absolute_real_path(venv_root) if venv_root is not None else None
    parent = _choose_guard_parent(resolved_project_root, resolved_exec_cwd, base_dir)
    created = Path(os.path.realpath(tempfile.mkdtemp(prefix=_GUARD_DIR_PREFIX, dir=parent)))
    failure_marker = created / _FAILURE_MARKER_NAME
    loaded_marker = created / _LOADED_MARKER_NAME
    try:
        source = _render_sitecustomize(
            project_root=resolved_project_root,
            exec_cwd=resolved_exec_cwd,
            venv_root=resolved_venv_root,
            guard_dir=str(created),
            failure_marker=str(failure_marker),
            loaded_marker=str(loaded_marker),
        )
        (created / "sitecustomize.py").write_text(source, encoding="utf-8", newline="\n")
    except BaseException:
        try:
            isolation._remove_readonly_copy(created)
        except FileNotFoundError:
            pass
        raise
    return ReplayImportGuard(
        guard_dir=created, failure_marker=failure_marker, loaded_marker=loaded_marker
    )


def build_isolated_pythonpath(*, guard_dir: Path, exec_cwd: Path) -> str:
    """Return the isolated ``PYTHONPATH`` value: guard dir, replay src/ and replay root only."""
    entries = [str(guard_dir)]
    src_dir = exec_cwd / "src"
    if src_dir.is_dir():
        entries.append(str(src_dir))
    entries.append(str(exec_cwd))
    return os.pathsep.join(entries)


def _consume_env_prefix(tokens: list[str]) -> list[str]:
    """Drop a leading ``env`` invocation and its options, leaving the wrapped command."""
    rest = tokens[1:]
    index = 0
    while index < len(rest):
        token = rest[index]
        if _ENV_ASSIGNMENT_RE.match(token):
            index += 1
            continue
        if token == "--":
            index += 1
            break
        if token.startswith("-"):
            index += 1
            if token in _ENV_VALUE_OPTIONS and index < len(rest):
                index += 1
            continue
        break
    return rest[index:]


def _skip_runner_run_options(tokens: list[str]) -> list[str]:
    """Drop value-taking and boolean ``run`` options. ``-m``/``--module`` becomes ``python -m``."""
    index = 0
    limit = len(tokens)
    while index < limit:
        token = tokens[index]
        if token == "--":
            return tokens[index + 1 :]
        if not token.startswith("-"):
            return tokens[index:]
        option, sep, value = token.partition("=")
        if option in {"-m", "--module"}:
            module_args = ([value] if sep == "=" and value else []) + tokens[index + 1 :]
            return ["python", "-m", *module_args]
        if sep == "" and option in _RUNNER_RUN_VALUE_OPTIONS:
            index += 2
            continue
        index += 1
    return tokens[index:]


def _consume_runner_invocation(tokens: list[str]) -> list[str] | None:
    """Return argv after ``uv|poetry|pipenv [global opts] run [runner opts]``.

    ``None`` when this is not a ``run`` invocation (``uv pip install`` stays intact).
    """
    index = 1
    limit = len(tokens)
    while index < limit:
        token = tokens[index]
        if token == "run":
            return _skip_runner_run_options(tokens[index + 1 :])
        if token == "--" or not token.startswith("-"):
            return None
        option, sep, _value = token.partition("=")
        index += 1
        if sep == "" and option in _RUNNER_GLOBAL_VALUE_OPTIONS and index < limit:
            index += 1
    return None


def _peel_command_wrappers(tokens: list[str]) -> list[str]:
    current = list(tokens)
    for _ in range(8):
        while current and _ENV_ASSIGNMENT_RE.match(current[0]):
            current = current[1:]
        if not current:
            return []
        head = _command_basename(current[0])
        if head == "env":
            current = _consume_env_prefix(current)
            continue
        if head in _RUNNER_NAMES:
            peeled = _consume_runner_invocation(current)
            if peeled is None:
                return current
            current = peeled
            continue
        return current
    return current


def _is_pythonpath_assignment(token: str) -> bool:
    name, sep, _value = token.partition("=")
    return sep == "=" and name.casefold() == "pythonpath"


def _is_pythonpath_name(token: str) -> bool:
    return token.casefold() == "pythonpath"


def _env_overrides_pythonpath(tokens: list[str]) -> bool:
    """True when an ``env`` argv clears or replaces ``PYTHONPATH``."""
    index = 1
    while index < len(tokens):
        token = tokens[index]
        if _is_pythonpath_assignment(token):
            return True
        folded = token.casefold()
        if folded in {"-i", "--ignore-environment"}:
            return True
        if folded.startswith("--unset="):
            if token.split("=", 1)[1].casefold() == "pythonpath":
                return True
            index += 1
            continue
        if folded == "--unset" or folded == "-u":
            name = tokens[index + 1] if index + 1 < len(tokens) else ""
            if _is_pythonpath_name(name):
                return True
            index += 2
            continue
        if (
            token[:2].casefold() == "-u"
            and not token.startswith("--")
            and len(token) > 2
            and token[2:].casefold() == "pythonpath"
        ):
            return True
        if token == "--":
            return False
        if token.startswith("-"):
            index += 1
            option = token.split("=", 1)[0]
            if "=" not in token and option in _ENV_VALUE_OPTIONS and index < len(tokens):
                index += 1
            continue
        return False
    return False


def _layer_overrides_pythonpath(tokens: list[str]) -> bool:
    if any(_PS_PYTHONPATH_ASSIGN_RE.match(token) for token in tokens):
        return True
    index = 0
    while index < len(tokens) and _ENV_ASSIGNMENT_RE.match(tokens[index]):
        if _is_pythonpath_assignment(tokens[index]):
            return True
        index += 1
    if index >= len(tokens):
        return False
    head = _command_basename(tokens[index])
    args = tokens[index + 1 :]
    if head == "unset":
        return any(_is_pythonpath_name(token) for token in args)
    if head in {"export", "set"}:
        return any(_is_pythonpath_assignment(token) for token in args)
    if head in {"remove-item", "del"}:
        return any(_PS_PYTHONPATH_ITEM_RE.fullmatch(token) for token in args)
    if head == "env":
        return _env_overrides_pythonpath(tokens[index:])
    return False


def _pythonpath_bypass_reason(tokens: list[str]) -> str | None:
    current = list(tokens)
    for _ in range(8):
        if _layer_overrides_pythonpath(current):
            return _PYTHONPATH_BYPASS_REASON
        while current and _ENV_ASSIGNMENT_RE.match(current[0]):
            current = current[1:]
        if not current:
            return None
        head = _command_basename(current[0])
        if head == "env":
            current = _consume_env_prefix(current)
            continue
        if head in _RUNNER_NAMES:
            peeled = _consume_runner_invocation(current)
            if peeled is None:
                return None
            current = peeled
            continue
        return None
    return None


def _python_bypass_flag(tokens: list[str]) -> str | None:
    if not tokens or not _is_python_command(_command_basename(tokens[0])):
        return None
    index = 1
    while index < len(tokens):
        token = tokens[index]
        if not token.startswith("-") or token == "-":
            return None
        if token == "--":
            return None
        if token.startswith("--"):
            if token == "--check-hash-based-pycs" and index + 1 < len(tokens):
                index += 2
            else:
                index += 1
            continue
        chars = token[1:]
        if not chars:
            return None
        position = 0
        while position < len(chars):
            char = chars[position]
            if char in _PYTHON_BYPASS_FLAGS:
                return f"python -{char} bypasses the replay import guard"
            if char in ("c", "m"):
                # Everything after -c/-m belongs to the payload or module, never the interpreter.
                return None
            if char in _PYTHON_VALUE_SHORT_OPTIONS:
                # -W <arg> / -X <opt> consume the rest of this token or the following token.
                if position + 1 == len(chars):
                    index += 1
                break
            position += 1
        index += 1
    return None


def _segment_tokens(segment: str) -> list[str]:
    tokens: list[str] = []
    for token, _start, _end in _tokenize_command_spans(segment):
        if token.startswith("#"):
            break
        tokens.append(token)
    return tokens


def _command_substitutions(segment: str) -> list[str]:
    """Inner text of unquoted or double-quoted ``$(...)`` command substitutions."""
    found: list[str] = []
    quote: str | None = None
    index = 0
    length = len(segment)
    while index < length:
        char = segment[index]
        if quote == "'":
            if char == "'":
                quote = None
            index += 1
            continue
        if quote == '"':
            if char == '"':
                quote = None
                index += 1
                continue
            if char == "\\" and index + 1 < length:
                index += 2
                continue
        elif char in "'\"":
            quote = char
            index += 1
            continue
        if segment.startswith("$(", index):
            inner, end = _matching_paren(segment, index + 2)
            if end is None:
                index += 2
                continue
            found.append(inner)
            index = end
            continue
        index += 1
    return found


def _matching_paren(text: str, start: int) -> tuple[str, int | None]:
    depth = 1
    quote: str | None = None
    index = start
    length = len(text)
    while index < length:
        char = text[index]
        if quote is not None:
            if char == quote:
                quote = None
            elif quote == '"' and char == "\\" and index + 1 < length:
                index += 2
                continue
            index += 1
            continue
        if char in "'\"":
            quote = char
            index += 1
            continue
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return text[start:index], index + 1
        index += 1
    return "", None


def _matching_group_end(text: str, start: int, opener: str) -> int | None:
    closer = ")" if opener == "(" else "}"
    depth = 1
    quote: str | None = None
    index = start
    length = len(text)
    while index < length:
        char = text[index]
        if quote is not None:
            if char == quote:
                quote = None
            elif quote == '"' and char == "\\" and index + 1 < length and text[index + 1] == '"':
                index += 2
                continue
            index += 1
            continue
        if char in "'\"":
            quote = char
            index += 1
            continue
        if char == opener:
            depth += 1
        elif char == closer:
            depth -= 1
            if depth == 0:
                return index
        index += 1
    return None


def _leading_group_body(text: str) -> str | None:
    """Inner text of a leading ``(...)`` or ``{ ...; }`` group, even with a trailing redirect."""
    stripped = text.lstrip()
    if not stripped or stripped[0] not in "({":
        return None
    end = _matching_group_end(stripped, 1, stripped[0])
    if end is None:
        return None
    inner = stripped[1:end].strip()
    if stripped[0] == "{" and inner.endswith(";"):
        inner = inner[:-1].strip()
    if not inner or inner == text.strip():
        return None
    return inner


def _env_split_payloads(text: str) -> list[str]:
    """Payloads of ``env -S`` / ``env --split-string`` / ``env --split-string=...``."""
    tokens = _segment_tokens(text)
    index = 0
    while index < len(tokens) and _ENV_ASSIGNMENT_RE.match(tokens[index]):
        index += 1
    if index >= len(tokens) or _command_basename(tokens[index]) != "env":
        return []
    index += 1
    while index < len(tokens):
        token = tokens[index]
        if _ENV_ASSIGNMENT_RE.match(token):
            index += 1
            continue
        if token == "--":
            return []
        option, sep, value = token.partition("=")
        if option == "-S" or option.casefold() == "--split-string":
            if sep == "=":
                return [value] if value else []
            if index + 1 < len(tokens):
                return [tokens[index + 1]]
            return []
        if token.startswith("-"):
            index += 1
            if sep == "" and option in _ENV_VALUE_OPTIONS and index < len(tokens):
                index += 1
            continue
        return []
    return []


def _span_tokens(text: str) -> list[tuple[str, int, int]]:
    return [
        (token, start, end)
        for token, start, end in _tokenize_command_spans(text)
        if not token.startswith("#")
    ]


def _skip_env_span(spans: list[tuple[str, int, int]], env_index: int) -> int:
    index = env_index + 1
    limit = len(spans)
    while index < limit:
        token = spans[index][0]
        if _ENV_ASSIGNMENT_RE.match(token):
            index += 1
            continue
        if token == "--":
            return index + 1
        if token.startswith("-"):
            index += 1
            if token in _ENV_VALUE_OPTIONS and index < limit:
                index += 1
            continue
        break
    return index


def _runner_command_span(spans: list[tuple[str, int, int]], runner_index: int) -> int | None:
    index = runner_index + 1
    limit = len(spans)
    while index < limit:
        token = spans[index][0]
        if token == "run":
            return _run_command_span(spans, index + 1)
        if token == "--" or not token.startswith("-"):
            return None
        option, sep, _value = token.partition("=")
        index += 1
        if sep == "" and option in _RUNNER_GLOBAL_VALUE_OPTIONS and index < limit:
            index += 1
    return None


def _run_command_span(spans: list[tuple[str, int, int]], index: int) -> int:
    limit = len(spans)
    while index < limit:
        token = spans[index][0]
        if token == "--":
            return index + 1
        if not token.startswith("-"):
            return index
        option, sep, _value = token.partition("=")
        if option in {"-m", "--module"}:
            return index
        if sep == "" and option in _RUNNER_RUN_VALUE_OPTIONS:
            index += 2
            continue
        index += 1
    return index


def _wrapper_suffix_text(text: str) -> str | None:
    """Original text of the command after leading assignments, ``env``, and runner wrappers."""
    spans = _span_tokens(text)
    if not spans:
        return None
    index = 0
    for _ in range(8):
        while index < len(spans) and _ENV_ASSIGNMENT_RE.match(spans[index][0]):
            index += 1
        if index >= len(spans):
            return None
        head = _command_basename(spans[index][0])
        if head == "env":
            index = _skip_env_span(spans, index)
            continue
        if head in _RUNNER_NAMES:
            nxt = _runner_command_span(spans, index)
            if nxt is None:
                return text[spans[index][1] :]
            index = nxt
            continue
        return text[spans[index][1] :]
    return None


def _shell_payloads(text: str) -> list[str]:
    """``sh -c`` / ``cmd /c`` payloads of the raw text and of the wrapper-peeled suffix."""
    candidates = [text]
    suffix = _wrapper_suffix_text(text)
    if suffix is not None:
        stripped = suffix.strip()
        if stripped and stripped != text.strip():
            candidates.append(stripped)
    found: list[str] = []
    for candidate in candidates:
        unwrapped = _unwrap_shell_command(candidate)
        if unwrapped is None:
            continue
        payload = unwrapped.strip()
        if payload and payload != text.strip() and payload not in found:
            found.append(payload)
    return found


def _segment_bypasses_import_guard(segment: str, depth: int) -> str | None:
    if depth > _MAX_COMMAND_DEPTH:
        return None
    text = segment.strip()
    if not text:
        return None
    if _PS_PYTHONPATH_ASSIGN_SEARCH_RE.search(text):
        return _PYTHONPATH_BYPASS_REASON
    grouped = _strip_outer_grouping(text)
    if grouped != text:
        return _command_bypasses_import_guard(grouped, depth + 1)
    leading = _leading_group_body(text)
    if leading is not None:
        return _command_bypasses_import_guard(leading, depth + 1)
    for inner in _command_substitutions(text):
        inner_text = inner.strip()
        if inner_text:
            reason = _command_bypasses_import_guard(inner_text, depth + 1)
            if reason is not None:
                return reason
    for payload in _env_split_payloads(text):
        payload_text = payload.strip()
        if not payload_text:
            continue
        # `env -S "-u PYTHONPATH python"` is the same argv as `env -u PYTHONPATH python`.
        reason = _command_bypasses_import_guard(payload_text, depth + 1)
        if reason is None:
            reason = _command_bypasses_import_guard(f"env {payload_text}", depth + 1)
        if reason is not None:
            return reason
    tokens = _segment_tokens(text)
    if tokens:
        reason = _pythonpath_bypass_reason(tokens)
        if reason is not None:
            return reason
        reason = _python_bypass_flag(_peel_command_wrappers(tokens))
        if reason is not None:
            return reason
    if depth < 4:
        for unwrapped in _shell_payloads(text):
            reason = _command_bypasses_import_guard(unwrapped, depth + 1)
            if reason is not None:
                return reason
    return None


def _command_bypasses_import_guard(cmd: str, depth: int) -> str | None:
    text = _strip_ansi(cmd)
    if not text.strip() or depth > _MAX_COMMAND_DEPTH:
        return None
    for _separator, segment in _top_level_segments(text):
        stripped = segment.strip()
        if not stripped:
            continue
        reason = _segment_bypasses_import_guard(stripped, depth)
        if reason is not None:
            return reason
    return None


def command_bypasses_import_guard(cmd: str) -> str | None:
    """Return a reason when ``cmd`` bypasses the replay import guard.

    Detects Python ``-I``/``-E``/``-S``, shell grouping and ``$(...)`` substitutions, runner global
    options before ``run``, and any clearing or overriding of ``PYTHONPATH``.
    """
    return _command_bypasses_import_guard(cmd, 0)


def _tokens_invoke_python(tokens: list[str]) -> bool:
    peeled = _peel_command_wrappers(tokens)
    if not peeled:
        return False
    head = _command_basename(peeled[0])
    return _is_python_command(head) or head in _PYTHON_CLI_NAMES


def _segment_invokes_python(segment: str, depth: int) -> bool:
    if depth > _MAX_COMMAND_DEPTH:
        return False
    text = segment.strip()
    if not text:
        return False
    grouped = _strip_outer_grouping(text)
    if grouped != text:
        return _command_invokes_python(grouped, depth + 1)
    leading = _leading_group_body(text)
    if leading is not None and _command_invokes_python(leading, depth + 1):
        return True
    for inner in _command_substitutions(text):
        if inner.strip() and _command_invokes_python(inner.strip(), depth + 1):
            return True
    for payload in _env_split_payloads(text):
        payload_text = payload.strip()
        if payload_text and (
            _command_invokes_python(payload_text, depth + 1)
            or _command_invokes_python(f"env {payload_text}", depth + 1)
        ):
            return True
    tokens = _segment_tokens(text)
    if tokens and _tokens_invoke_python(tokens):
        return True
    if depth < 4:
        for unwrapped in _shell_payloads(text):
            if _command_invokes_python(unwrapped, depth + 1):
                return True
    return False


def _command_invokes_python(cmd: str, depth: int) -> bool:
    text = _strip_ansi(cmd)
    if not text.strip() or depth > _MAX_COMMAND_DEPTH:
        return False
    for _separator, segment in _top_level_segments(text):
        if _segment_invokes_python(segment.strip(), depth):
            return True
    return False


def command_invokes_python(cmd: str) -> bool:
    """Return True when any segment launches Python or a Python test/lint entrypoint."""
    return _command_invokes_python(cmd, 0)
