"""Failsafe cross-platform hook shim bundled with the Oh-Bros Antigravity plugin.

Delegates to the installed Oh-Bros runtime. If Oh-Bros is temporarily unavailable
(for example mid-upgrade via `uv tool upgrade` on Windows), degrades gracefully so the
host terminal is never bricked.
"""

from __future__ import annotations

import json
import subprocess
import sys


def _fallback_output(event: str) -> dict:
    if event == "pre-tool":
        return {"decision": "ask"}
    if event == "stop":
        return {"decision": "allow"}
    # Session injection and post-tool tracking are optional when the CLI is unavailable.
    return {}


def main() -> int:
    if len(sys.argv) < 3:
        sys.stdout.write("{}\n")
        return 0
    cli_exe = sys.argv[1]
    event = sys.argv[-1]
    command = [cli_exe, "hook", event]
    new_event = event in ("post-tool", "pre-invocation")
    if new_event and len(sys.argv) == 4:
        # The standalone CLI can still ship with its legacy event allowlist.
        command = [sys.argv[2], "-m", "oh_bros.hooks_cmd", event]
    stdin_bytes = sys.stdin.buffer.read()

    try:
        proc = subprocess.run(
            command,
            input=stdin_bytes,
            capture_output=True,
            timeout=4 if new_event else 9,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            sys.stdout.buffer.write(proc.stdout)
            sys.stdout.buffer.flush()
            return 0
    except Exception:
        pass

    sys.stdout.write(json.dumps(_fallback_output(event)) + "\n")
    sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
