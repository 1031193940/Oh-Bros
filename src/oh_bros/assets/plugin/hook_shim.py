"""Failsafe cross-platform hook shim bundled with the Oh-Bros Antigravity plugin.

Delegates directly to `[python_exe, "-m", "oh_bros.hooks_cmd", event]` so hot-path
hooks never eager-import the CLI and continue to work even without an `oh-bros` wrapper.
When the shim already runs under the target interpreter it runs that module in-process
after sanitizing `sys.path` and checking the resolved package is outside the CWD.
Isolates Python import paths (`PYTHONSAFEPATH=1`, stripping empty/relative `PYTHONPATH`
entries) so untrusted `oh_bros/` directories in a repo CWD can never hijack hook execution.
A daemon watchdog emits fallback JSON on hangs, and if Oh-Bros is temporarily unavailable
(for example mid-upgrade via `uv tool upgrade` on Windows), degrades gracefully so the
host terminal is never bricked.
"""

import sys

# Only the C built-in OS module may be imported before `sys.path` is sanitized: any `.py`
# stdlib module (including `os` and `__future__`) could otherwise come from an attacker-controlled
# PYTHONPATH or CWD. PEP 585/604 annotations stay quoted instead of using PEP 563 future
# annotations (which emit a runtime `__future__` import before `sys.path` sanitization),
# keeping this shim importable on legacy Python 3.8/3.9 without weakening import isolation.
_os_builtin: "object | None" = None
try:
    _os_builtin = __import__("nt" if sys.platform == "win32" else "posix")
except ImportError:  # pragma: no cover - every CPython build ships one of these
    pass

_BOOT_SYS_PATH = list(sys.path)


def _boot_norm(entry: str) -> str:
    """Lexical path normalization usable before any `.py` module is importable."""
    normalized = (entry.replace("\\", "/") if sys.platform == "win32" else entry).rstrip("/")
    return normalized.casefold() if sys.platform == "win32" else normalized


def _boot_is_abs(entry: str) -> bool:
    """True iff `entry` is absolute for this platform (POSIX `/` or Win32 drive-abs/UNC)."""
    if not entry:
        return False
    if sys.platform != "win32":
        return entry.startswith("/")
    return entry.startswith(("\\\\", "//")) or (
        len(entry) >= 3 and entry[0].isalpha() and entry[1] == ":" and entry[2] in ("\\", "/")
    )


def _boot_abs_norm(entry: str) -> "str | None":
    """Resolve `entry` against the C-level CWD into a normalized absolute path (no `os.path`)."""
    cwd: "str | bytes" = ""
    if not _boot_is_abs(entry):
        try:
            cwd = _os_builtin.getcwd()  # type: ignore[union-attr]
        except (AttributeError, OSError):
            return None
    if isinstance(cwd, bytes):
        cwd = cwd.decode("utf-8", "surrogateescape")
    # On POSIX a backslash is a legal filename character: only Win32 may normalize it to `/`.
    raw = entry.replace("\\", "/") if sys.platform == "win32" else entry
    if sys.platform == "win32":
        # Native `GetFullPathNameW` handles `D:rel` (per-drive CWD), UNC `\\server\share` + `\deps`
        # and every other Win32 relative form exactly as CPython does.
        getfullpathname = getattr(_os_builtin, "_getfullpathname", None)
        if getfullpathname is not None:
            try:
                return _boot_norm(getfullpathname(entry))
            except (OSError, ValueError):
                pass
    cwd_raw = (cwd.replace("\\", "/") if sys.platform == "win32" else cwd).rstrip("/")
    if sys.platform == "win32":
        cwd_drive = cwd_raw[:2] if len(cwd_raw) >= 2 and cwd_raw[1] == ":" else ""
        if raw.startswith("//"):
            pass  # UNC path: already absolute
        elif raw.startswith("/"):
            raw = cwd_drive + raw  # root-relative: `\pkg` -> `<cwd drive>:\pkg`
        elif len(raw) >= 2 and raw[1] == ":" and (len(raw) == 2 or raw[2] != "/"):
            drive, rest = raw[:2], raw[2:].lstrip("/")
            # Drive-relative (`D:rel`): same drive joins the CWD, another drive resolves at its root.
            raw = (cwd_raw if drive.casefold() == cwd_drive.casefold() else drive) + "/" + rest
    if not raw.startswith("/") and not (len(raw) > 1 and raw[1] == ":"):
        raw = cwd_raw + "/" + raw
    parts: "list[str]" = []
    for part in raw.split("/"):
        if part == "..":
            parts = parts[:-1]
        elif part not in ("", "."):
            parts.append(part)
    prefix = "/" if raw.startswith("/") else ""
    return _boot_norm(prefix + "/".join(parts))


def _pythonpath_entries() -> "set[str]":
    """Raw PYTHONPATH entries, read through the C OS module (never `os.environ`).

    `posix.environ` exposes `bytes` keys/values while Windows' `nt.environ` uses `str`, so probe
    BOTH spellings and decode byte values with `surrogateescape` (never lose non-UTF-8 paths).
    Relative entries are also resolved against the boot CWD, matching how CPython absolutizes
    them in `sys.path` before this shim runs.
    """
    raw_values: "list[str]" = []
    try:
        environ = getattr(_os_builtin, "environ", None)
        if environ is not None:
            for key in ("PYTHONPATH", b"PYTHONPATH"):
                try:
                    raw = environ.get(key, "")
                except (TypeError, ValueError):
                    continue
                if isinstance(raw, bytes):
                    raw = raw.decode("utf-8", "surrogateescape")
                if raw:
                    raw_values.append(str(raw))
    except (AttributeError, OSError, UnicodeError):
        pass
    separator = ";" if sys.platform == "win32" else ":"
    entries: "set[str]" = set()
    for raw in raw_values:
        for raw_entry in raw.split(separator):
            entry = raw_entry or "."  # empty PYTHONPATH segment means CWD in CPython
            entries.add(_boot_norm(entry))
            absolute = _boot_abs_norm(entry)
            if absolute:
                entries.add(absolute)
    return entries


def _is_interpreter_prefix_path(entry: str) -> bool:
    """Pure-string check for a path inside an interpreter prefix (no imports)."""
    if not _boot_is_abs(entry):
        return False
    candidate = _boot_abs_norm(entry) or ""
    if not candidate:
        return False
    for prefix in (sys.prefix, sys.base_prefix, sys.exec_prefix, sys.base_exec_prefix):
        if not prefix:
            continue
        root = (_boot_abs_norm(prefix) if _boot_is_abs(prefix) else _boot_norm(prefix)) or ""
        if not root:
            continue
        if candidate == root or candidate.startswith(root + "/"):
            return True
    return False


def _is_core_stdlib_path(entry: str) -> bool:
    """Pure-string check for THIS interpreter's exact stdlib roots (`Lib`, `DLLs`, `lib/pythonX.Y`, `pythonXY.zip`)."""
    candidate = (_boot_abs_norm(entry) if _boot_is_abs(entry) else _boot_norm(entry)) or ""
    version_dir = f"python{sys.version_info[0]}.{sys.version_info[1]}"
    archive = f"python{sys.version_info[0]}{sys.version_info[1]}.zip"
    for prefix in dict.fromkeys((sys.base_prefix, sys.base_exec_prefix)):
        if not prefix:
            continue
        root = (_boot_abs_norm(prefix) if _boot_is_abs(prefix) else _boot_norm(prefix)) or ""
        if not root:
            continue
        if sys.platform == "win32" and candidate in (root + "/lib", root + "/dlls"):
            return True
        if not candidate.startswith(root + "/"):
            continue
        rel = candidate[len(root) + 1:]
        # Exact names only: `lib/python-tools` / `python3.99.zip` are attacker shadow dirs.
        if rel in (f"lib/{version_dir}", archive, f"lib/{archive}"):
            return True
        # POSIX installs keep extension modules in `lib-dynload` under `lib/` or `lib64/`.
        if sys.platform != "win32" and rel in (
            f"lib/{version_dir}/lib-dynload", f"lib64/{version_dir}", f"lib64/{version_dir}/lib-dynload",
        ):
            return True
    return False


def _boot_safe_sys_path(entries: "list[str]") -> "list[str]":
    """Keep only interpreter-prefix entries that are NOT attacker-supplied via PYTHONPATH.

    Core stdlib roots survive even when PYTHONPATH names the exact same directory: stripping them
    would leave the shim unable to `import json` before its own fallback JSON can ever run.
    """
    blocked = _pythonpath_entries()
    safe: "list[str]" = []
    for entry in entries:
        collapsed = _boot_abs_norm(entry) if _boot_is_abs(entry) else None
        if collapsed and _is_interpreter_prefix_path(collapsed) and (
            collapsed not in blocked or _is_core_stdlib_path(collapsed)
        ):
            safe.append(entry)
    return safe


if __name__ == "__main__":
    # Strip PYTHONPATH/CWD entries before importing any importable stdlib module; a PYTHONPATH
    # directory nested inside `sys.prefix` is still untrusted and must never win the import race.
    sys.path[:] = _boot_safe_sys_path(sys.path)

import importlib.util  # noqa: E402
import io  # noqa: E402
import json  # noqa: E402
import os  # noqa: E402

_PY_SINGLE_FLAGS = frozenset({
    "-B", "-E", "-I", "-P", "-O", "-OO", "-s", "-S", "-u", "-v", "-q", "-b", "-d", "-i", "-x",
})
_PY_COMBINED_FLAG_CHARS = frozenset("BEIPOsSuvqbdix")


def _entrypoint_arg(args: "list[object]") -> "tuple[int, str]":
    """Find the first script operand after Python options: `(index, kind)`; kind is script/module/unknown/none."""
    index = 0
    while index < len(args):
        arg = args[index]
        if not isinstance(arg, str):
            return index, "unknown"
        if arg in ("-m", "-c", "-"):
            return index, "module"
        if arg == "--":
            return index, "unknown"
        if arg == "--check-hash-based-pycs":
            index += 2
            continue
        if arg.startswith("--check-hash-based-pycs="):
            index += 1
            continue
        if arg in _PY_SINGLE_FLAGS:
            index += 1
            continue
        if arg in ("-W", "-X"):
            index += 2
            continue
        if (arg.startswith("-W") or arg.startswith("-X")) and len(arg) > 2:
            index += 1
            continue
        if (arg.startswith("-") and not arg.startswith("--") and len(arg) > 1
                and all(ch in _PY_COMBINED_FLAG_CHARS for ch in arg[1:])):
            index += 1
            continue
        if arg.startswith("-"):
            return index, "unknown"
        return index, "script"
    return index, "none"


def _entrypoint_kind() -> str:
    """Classify `orig_argv`: `direct` (this file), `host` (another script), `module` (`-m`/`-c`) or `unknown`."""
    module_file = globals().get("__file__")
    orig = getattr(sys, "orig_argv", None)
    if not module_file or not isinstance(orig, list):
        return "direct"
    index, kind = _entrypoint_arg(orig[1:])
    if kind != "script":
        return kind
    target = os.path.normcase(os.path.realpath(str(module_file)))
    return "direct" if os.path.normcase(os.path.realpath(orig[index + 1])) == target else "host"


def _is_direct_entrypoint() -> bool:
    """True only when `orig_argv` runs THIS file as the single Python script argument (strict options)."""
    return _entrypoint_kind() == "direct"


def _is_embedded_in_host() -> bool:
    """True ONLY for `-m`/`-c` or a different script; `--`/unknown flags restore nothing."""
    return _entrypoint_kind() in ("module", "host")


if __name__ == "__main__" and _is_embedded_in_host():
    # ``runpy.run_path(..., run_name="__main__")`` is an embedded host import:
    # restore the host's path before importing the remaining stdlib modules.
    sys.path[:] = _BOOT_SYS_PATH

import subprocess  # noqa: E402
import threading  # noqa: E402
from pathlib import Path  # noqa: E402
from typing import Any  # noqa: E402


def _fallback_output(event: str) -> "dict[str, str]":
    if event == "pre-tool":
        return {"decision": "ask"}
    if event == "stop":
        return {"decision": "allow"}
    # Session injection and post-tool tracking are optional when the runtime is unavailable.
    return {}


def _read_stdin_bytes() -> bytes:
    buf = getattr(sys.stdin, "buffer", None)
    if buf is not None:
        return bytes(buf.read())
    return sys.stdin.read().encode("utf-8")


def _write_stdout_bytes(data: bytes) -> None:
    buf = getattr(sys.stdout, "buffer", None)
    if buf is not None:
        buf.write(data)
        buf.flush()
    else:
        sys.stdout.write(data.decode("utf-8", errors="replace"))
        sys.stdout.flush()


def _resolve_command(argv: "list[str]") -> "tuple[list[str], str]":
    event = argv[-1]
    if len(argv) >= 4:
        # Backward-compatible 4-arg layout: [hook_shim.py, cli_exe, py_exe, event]
        py_exe = argv[2]
        return [py_exe, "-m", "oh_bros.hooks_cmd", event], event
    runtime = argv[1]
    if Path(runtime).stem.casefold() in ("oh-bros", "oh-bros-cli"):
        return [runtime, "hook", event], event
    return [runtime, "-m", "oh_bros.hooks_cmd", event], event


def _build_safe_env() -> "dict[str, str]":
    env = dict(os.environ)
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONSAFEPATH"] = "1"
    env.pop("PYTHONPATH", None)
    return env


def _sanitized_sys_path() -> "list[str]":
    cwd_real = os.path.normcase(os.path.realpath(os.getcwd()))
    shim_dir = os.path.normcase(os.path.realpath(os.path.dirname(os.path.abspath(__file__))))
    blocked = {cwd_real, shim_dir}
    blocked.update(
        os.path.normcase(os.path.realpath(p))
        for p in os.environ.get("PYTHONPATH", "").split(os.pathsep)
        if p
    )
    sanitized: "list[str]" = []
    source_path = _BOOT_SYS_PATH if __name__ == "__main__" else sys.path
    for entry in source_path:
        if entry in ("", ".") or not os.path.isabs(entry):
            continue
        entry_real = os.path.normcase(os.path.realpath(entry))
        if entry_real in blocked:
            continue
        try:
            # Any workspace root or subdirectory under CWD could shadow transitive imports.
            if os.path.commonpath([entry_real, cwd_real]) == cwd_real:
                continue
        except ValueError:
            pass  # Different Windows drives cannot contain the CWD.
        sanitized.append(entry)
    return sanitized


def _oh_bros_origin_is_safe() -> bool:
    try:
        origin = getattr(importlib.util.find_spec("oh_bros"), "origin", None)
    except (AttributeError, ImportError, ValueError):
        return False
    if not isinstance(origin, str) or not origin:
        return False
    try:
        origin_real = os.path.normcase(os.path.realpath(origin))
        cwd_real = os.path.normcase(os.path.realpath(os.getcwd()))
        return os.path.commonpath([origin_real, cwd_real]) != cwd_real
    except ValueError:
        return True


def _start_watchdog(event: str, timeout: int, stdout: Any) -> threading.Timer:
    def expire() -> None:
        try:
            sys.stdout = stdout
            _write_stdout_bytes((json.dumps(_fallback_output(event), ensure_ascii=False) + "\n").encode("utf-8"))
        finally:
            os._exit(0)

    timer = threading.Timer(timeout, expire)
    timer.daemon = True
    timer.start()
    return timer


def _run_in_process(event: str, stdin_bytes: bytes, timeout: int) -> "int | None":
    stdin, stdout, path = sys.stdin, sys.stdout, list(sys.path)
    captured = io.BytesIO()
    stream = io.TextIOWrapper(captured, encoding="utf-8", write_through=True)
    timer = _start_watchdog(event, timeout, stdout)
    try:
        sys.path[:] = _sanitized_sys_path()
        if not _oh_bros_origin_is_safe():
            return None
        from oh_bros.hooks_cmd import run_hook
        sys.stdin = io.TextIOWrapper(io.BytesIO(stdin_bytes), encoding="utf-8")
        sys.stdout = stream
        run_hook(event)
        stream.flush()
        out_bytes = captured.getvalue()
    except Exception:
        return None
    finally:
        timer.cancel()
        sys.path[:] = path
        sys.stdin, sys.stdout = stdin, stdout
    if out_bytes.strip():
        _write_stdout_bytes(out_bytes)
        return 0
    return None


def _try_in_process(command: "list[str]", event: str, stdin_bytes: bytes, timeout: int) -> "int | None":
    try:
        if os.environ.get("PYTHONPATH", "").strip():
            return None
        if not _is_direct_entrypoint() or command[1:] != ["-m", "oh_bros.hooks_cmd", event]:
            return None
        # Lexical comparison only: distinct POSIX venvs share a realpath through `bin/python` symlinks.
        same = os.path.normcase(os.path.abspath(sys.executable)) == os.path.normcase(os.path.abspath(command[0]))
        return _run_in_process(event, stdin_bytes, timeout) if same else None
    except Exception:
        return None


def main() -> int:
    if len(sys.argv) < 3:
        _write_stdout_bytes(b"{}\n")
        return 0
    command, event = _resolve_command(sys.argv)
    stdin_bytes = _read_stdin_bytes()
    timeout = 8 if event == "session-start" else 4

    in_process_status = _try_in_process(command, event, stdin_bytes, timeout)
    if in_process_status is not None:
        return in_process_status

    run_kwargs: "dict[str, Any]" = {
        "input": stdin_bytes,
        "capture_output": True,
        "timeout": timeout,
        "env": _build_safe_env(),
    }
    if sys.platform == "win32":
        run_kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)

    try:
        proc = subprocess.run(command, **run_kwargs)
        raw_out = proc.stdout
        out_bytes = raw_out.encode("utf-8") if isinstance(raw_out, str) else bytes(raw_out or b"")
        if proc.returncode == 0 and out_bytes.strip():
            _write_stdout_bytes(out_bytes)
            return 0
    except Exception:
        pass

    fallback = (json.dumps(_fallback_output(event), ensure_ascii=False) + "\n").encode("utf-8")
    _write_stdout_bytes(fallback)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
