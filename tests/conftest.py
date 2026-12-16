"""Suite-wide hermetic test environment.

Oh-Bros workers run tests with ``OH_BROS_DEPTH=1`` from a worktree under ``.oh-bros-wt`` and
developer hosts may export ``OH_BROS_*`` path or host-model variables. This fixture clears
inherited guard/host-model variables, redirects ``OH_BROS_*`` roots into ``tmp_path``, and moves
cwd to ``tmp_path`` (pytest ``--basetemp`` itself must stay outside ``.oh-bros-wt`` because some
module fixtures also ``chdir(tmp_path)``). Tests that exercise the guards set env/cwd explicitly.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

_GUARD_ENV = (
    "OH_BROS_DEPTH",
    "OH_BROS_ALLOW_WORKTREE_HOST",
    "OH_BROS_HOST_MODEL",
    "PLUGIN_DATA",
    # omp joins these roots to the host home; clear them so no host install/config leaks in.
    "PI_INSTALL_DIR",
    "PI_CONFIG_DIR",
    "OMP_DIR",
    "CURSOR_API_KEY",
    "GROK_BUILD_API_KEY",
    "CURSOR_AUTH_TOKEN",
    "GROK_BUILD_AUTH_TOKEN",
    "CURSOR_CONFIG_DIR",
    "CURSOR_API_ENDPOINT",
    "GEMINI_API_KEY",
    "AGY_ADC_AUTH",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GOOGLE_GEMINI_BASE_URL",
)
_PATH_ENV = {
    "OH_BROS_DATA_DIR": "data",
    "OH_BROS_CONFIG_DIR": "config",
    "OH_BROS_CACHE_DIR": "cache",
    "OH_BROS_WORKTREE_ROOT": "wt",
    "OH_BROS_GLOBAL_PLUGIN_DIR": "plugin",
    "KIMI_CODE_HOME": "kimi_code_home",
    "PI_CODING_AGENT_DIR": "omp_agent",
    "PI_NATIVES_DIR": "omp_natives",
}


@pytest.fixture(autouse=True)
def _hermetic_oh_bros_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for key in _GUARD_ENV:
        monkeypatch.delenv(key, raising=False)
    for key in list(os.environ):
        if key.upper().startswith("ANTIGRAVITY_"):
            monkeypatch.delenv(key)
    root = tmp_path / "_oh_bros_env"
    for key, name in _PATH_ENV.items():
        monkeypatch.setenv(key, str(root / name))
    monkeypatch.chdir(tmp_path)
