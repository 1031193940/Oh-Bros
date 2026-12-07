"""Failsafe cross-platform hook shim bundled with the Oh-Bros Antigravity plugin.

Delegates directly to `[python_exe, "-m", "oh_bros.hooks_cmd", event]` so hot-path
hooks never eager-import the CLI and continue to work even without an `oh-bros` wrapper.
Isolates Python import paths (`PYTHONSAFEPATH=1`, stripping empty/relative `PYTHONPATH`
entries) so untrusted `oh_bros/` directories in a repo CWD can never hijack hook execution.
If Oh-Bros is temporarily unavailable (for example mid-upgrade via `uv tool upgrade` on
Windows), degrades gracefully so the host terminal is never bricked.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any


def _fallback_output(event: str) -> dict[str, str]:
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


def _resolve_command(argv: list[str]) -> tuple[list[str], str]:
    event = argv[-1]
    if len(argv) >= 4:
        # Backward-compatible 4-arg layout: [hook_shim.py, cli_exe, py_exe, event]
        py_exe = argv[2]
        return [py_exe, "-m", "oh_bros.hooks_cmd", event], event
    runtime = argv[1]
    if Path(runtime).stem.casefold() in ("oh-bros", "oh-bros-cli"):
        return [runtime, "hook", event], event
    return [runtime, "-m", "oh_bros.hooks_cmd", event], event


def _build_safe_env() -> dict[str, str]:
    env = dict(os.environ)
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONSAFEPATH"] = "1"
    env.pop("PYTHONPATH", None)
    return env


def main() -> int:
    if len(sys.argv) < 3:
        _write_stdout_bytes(b"{}\n")
        return 0
    command, event = _resolve_command(sys.argv)
    stdin_bytes = _read_stdin_bytes()
    timeout = 8 if event == "session-start" else 4

    run_kwargs: dict[str, Any] = {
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
