"""Cross-platform 4-tier binary locators for coding agents.

Priority chain:
1. User override (`machine.yaml`)
2. `PATH` (`shutil.which` with `PATHEXT` awareness)
3. OS-specific locators:
   - Windows: MSIX (`WindowsApps`), `%LOCALAPPDATA%`, Uninstall Registry (`winreg`), `%USERPROFILE%\\.local\\bin`
   - macOS: `/Applications/*.app`, Homebrew (`/opt/homebrew/bin`, `/usr/local/bin`), `~/.local/bin`
   - Linux: `~/.local/bin`, `/usr/local/bin`, `~/.npm-global/bin`, `~/.cargo/bin`
4. Custom declarative CLI agents (`custom_agents.yaml`)
"""

from __future__ import annotations

import os
import platform
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

from oh_bros.contracts import BinaryCandidate

IS_WINDOWS = platform.system() == "Windows"
IS_MACOS = platform.system() == "Darwin"


def _entry_type_for(path: Path) -> str:
    suf = path.suffix.lower()
    if suf == ".exe":
        return "exe"
    if suf in (".cmd", ".bat"):
        return "cmd"
    if suf in (".ps1", ".sh", ".py", ".js"):
        return "script"
    return "exe"


def _dedupe_candidates(candidates: list[BinaryCandidate]) -> list[BinaryCandidate]:
    seen: set[str] = set()
    out: list[BinaryCandidate] = []
    for c in candidates:
        try:
            key = str(Path(c.path).resolve()).lower() if IS_WINDOWS else str(Path(c.path).resolve())
        except OSError:
            key = c.path.lower() if IS_WINDOWS else c.path
        if key not in seen:
            seen.add(key)
            out.append(c)
    return out


def _check_accessible(path: Path) -> tuple[bool, str | None]:
    try:
        if not path.exists():
            return False, "File does not exist"
        if not path.is_file():
            return False, "Not a file"
        if not os.access(path, os.R_OK):
            return False, "Permission denied"
        return True, None
    except OSError as exc:
        return False, str(exc)


def _locate_from_machine_override(agent_id: str, machine_cfg: dict[str, Any]) -> list[BinaryCandidate]:
    agents_cfg = machine_cfg.get("agents")
    if not isinstance(agents_cfg, dict):
        return []
    entry = agents_cfg.get(agent_id)
    if not isinstance(entry, dict):
        return []
    raw_paths: list[str] = []
    if isinstance(entry.get("binary"), str):
        raw_paths.append(entry["binary"])
    if isinstance(entry.get("candidates"), list):
        raw_paths.extend(str(p) for p in entry["candidates"] if isinstance(p, str))

    out: list[BinaryCandidate] = []
    for raw in raw_paths:
        p = Path(os.path.abspath(os.path.expanduser(raw)))
        ok, err = _check_accessible(p)
        out.append(
            BinaryCandidate(
                path=str(p),
                source="user_config",
                entry_type=_entry_type_for(p),
                accessible=ok,
                error=err,
            )
        )
    return out


def _locate_on_path(names: list[str]) -> list[BinaryCandidate]:
    out: list[BinaryCandidate] = []
    for name in names:
        found = shutil.which(name)
        if found:
            p = Path(os.path.abspath(found))
            ok, err = _check_accessible(p)
            out.append(
                BinaryCandidate(
                    path=str(p),
                    source="path",
                    entry_type=_entry_type_for(p),
                    accessible=ok,
                    error=err,
                )
            )
    return out


def _windows_uninstall_locations(pattern: str) -> list[Path]:
    """Query HKCU/HKLM 64-bit & 32-bit Uninstall registry keys directly via `winreg`."""
    if sys.platform != "win32":
        return []
    import winreg

    regex = re.compile(pattern, re.IGNORECASE)
    roots = [
        (winreg.HKEY_CURRENT_USER, r"Software\Microsoft\Windows\CurrentVersion\Uninstall"),
        (winreg.HKEY_LOCAL_MACHINE, r"Software\Microsoft\Windows\CurrentVersion\Uninstall"),
        (winreg.HKEY_LOCAL_MACHINE, r"Software\WOW6432Node\Microsoft\Windows\CurrentVersion\Uninstall"),
    ]
    found: list[Path] = []
    for hive, subkey in roots:
        try:
            with winreg.OpenKey(hive, subkey) as key:
                count = winreg.QueryInfoKey(key)[0]
                for i in range(count):
                    try:
                        name = winreg.EnumKey(key, i)
                        with winreg.OpenKey(key, name) as item:
                            display_name = ""
                            install_loc = ""
                            display_icon = ""
                            try:
                                display_name = str(winreg.QueryValueEx(item, "DisplayName")[0])
                            except OSError:
                                pass
                            if not regex.search(display_name):
                                continue
                            try:
                                install_loc = str(winreg.QueryValueEx(item, "InstallLocation")[0]).strip()
                            except OSError:
                                pass
                            try:
                                display_icon = str(winreg.QueryValueEx(item, "DisplayIcon")[0]).strip()
                            except OSError:
                                pass
                            if install_loc:
                                found.append(Path(install_loc))
                            elif display_icon:
                                icon_path = display_icon.split(",")[0].strip().strip('"')
                                if icon_path:
                                    found.append(Path(icon_path).parent)
                    except OSError:
                        continue
        except OSError:
            continue
    return found


def _windows_codex_msix_paths() -> list[BinaryCandidate]:
    """Locate Codex executables bundled inside WindowsApps MSIX packages & LocalAppData."""
    if not IS_WINDOWS:
        return []
    out: list[BinaryCandidate] = []

    # 1. Check %LOCALAPPDATA%\OpenAI\Codex\bin\*\codex.exe (often fastest & avoids WindowsApps ACL quirks)
    local_app = os.environ.get("LOCALAPPDATA")
    if local_app:
        codex_bin_root = Path(local_app) / "OpenAI" / "Codex" / "bin"
        if codex_bin_root.is_dir():
            for child in sorted(codex_bin_root.iterdir(), reverse=True)[:10]:
                exe = child / "codex.exe"
                if exe.exists():
                    ok, err = _check_accessible(exe)
                    out.append(
                        BinaryCandidate(
                            path=str(exe),
                            source="localappdata",
                            entry_type="exe",
                            accessible=ok,
                            error=err,
                        )
                    )

    # 2. Check WindowsApps OpenAI.Codex_* via Get-AppxPackage (fast targeted query) or direct scan
    win_apps = Path(os.environ.get("ProgramFiles", r"C:\Program Files")) / "WindowsApps"
    direct_hits: list[Path] = []
    try:
        if win_apps.is_dir():
            for child in win_apps.iterdir():
                if child.name.startswith("OpenAI.Codex_"):
                    exe = child / "app" / "resources" / "codex.exe"
                    if exe.exists():
                        direct_hits.append(exe)
    except OSError:
        pass

    if not direct_hits:
        # Fallback to targeted PowerShell Get-AppxPackage when WindowsApps listing is ACL-restricted
        try:
            creation = 0x08000000  # CREATE_NO_WINDOW
            res = subprocess.run(
                [
                    "powershell",
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    "(Get-AppxPackage -Name 'OpenAI.Codex*').InstallLocation",
                ],
                capture_output=True,
                text=True,
                timeout=5,
                creationflags=creation,
            )
            if res.returncode == 0:
                for line in res.stdout.splitlines():
                    loc = line.strip()
                    if loc:
                        exe = Path(loc) / "app" / "resources" / "codex.exe"
                        if exe.exists():
                            direct_hits.append(exe)
        except Exception:
            pass

    for exe in sorted(direct_hits, reverse=True)[:5]:
        ok, err = _check_accessible(exe)
        out.append(
            BinaryCandidate(
                path=str(exe),
                source="msix",
                entry_type="exe",
                accessible=ok,
                error=err,
            )
        )

    # 3. Check ~/.codex/.sandbox-bin/codex.exe as last fallback
    sandbox_exe = Path.home() / ".codex" / ".sandbox-bin" / "codex.exe"
    if sandbox_exe.exists():
        ok, err = _check_accessible(sandbox_exe)
        out.append(
            BinaryCandidate(
                path=str(sandbox_exe),
                source="known",
                entry_type="exe",
                accessible=ok,
                error=err,
            )
        )

    return out


def locate_claude_code(machine_cfg: dict[str, Any]) -> list[BinaryCandidate]:
    out = _locate_from_machine_override("claude-code", machine_cfg)
    out.extend(_locate_on_path(["claude"]))

    home = Path.home()
    known: list[Path] = []
    if IS_WINDOWS:
        known.extend(
            [
                home / ".local" / "bin" / "claude.exe",
                Path(os.environ.get("APPDATA", "")) / "npm" / "claude.cmd",
                Path(os.environ.get("LOCALAPPDATA", "")) / "Programs" / "claude" / "claude.exe",
            ]
        )
    else:
        known.extend(
            [
                home / ".local" / "bin" / "claude",
                Path("/opt/homebrew/bin/claude"),
                Path("/usr/local/bin/claude"),
                home / ".npm-global" / "bin" / "claude",
            ]
        )
    for p in known:
        if str(p) and p.exists():
            ok, err = _check_accessible(p)
            out.append(
                BinaryCandidate(
                    path=str(p),
                    source="known",
                    entry_type=_entry_type_for(p),
                    accessible=ok,
                    error=err,
                )
            )
    return _dedupe_candidates(out)


def locate_codex(machine_cfg: dict[str, Any]) -> list[BinaryCandidate]:
    out = _locate_from_machine_override("codex", machine_cfg)
    out.extend(_locate_on_path(["codex"]))

    if IS_WINDOWS:
        out.extend(_windows_codex_msix_paths())
        appdata = os.environ.get("APPDATA")
        if appdata:
            npm_codex = Path(appdata) / "npm" / "codex.cmd"
            if npm_codex.exists():
                ok, err = _check_accessible(npm_codex)
                out.append(
                    BinaryCandidate(
                        path=str(npm_codex),
                        source="known",
                        entry_type="cmd",
                        accessible=ok,
                        error=err,
                    )
                )
    elif IS_MACOS:
        for p in (
            Path("/Applications/Codex.app/Contents/Resources/codex"),
            Path("/opt/homebrew/bin/codex"),
            Path("/usr/local/bin/codex"),
            Path.home() / ".local" / "bin" / "codex",
        ):
            if p.exists():
                ok, err = _check_accessible(p)
                out.append(
                    BinaryCandidate(
                        path=str(p),
                        source="known",
                        entry_type="exe",
                        accessible=ok,
                        error=err,
                    )
                )
    else:
        for p in (
            Path.home() / ".local" / "bin" / "codex",
            Path("/usr/local/bin/codex"),
            Path.home() / ".npm-global" / "bin" / "codex",
        ):
            if p.exists():
                ok, err = _check_accessible(p)
                out.append(
                    BinaryCandidate(
                        path=str(p),
                        source="known",
                        entry_type="exe",
                        accessible=ok,
                        error=err,
                    )
                )

    return _dedupe_candidates(out)


def locate_cursor_agent(machine_cfg: dict[str, Any]) -> list[BinaryCandidate]:
    out = _locate_from_machine_override("cursor-agent", machine_cfg)
    names = ["cursor-agent.exe", "cursor-agent.cmd", "cursor-agent"] if IS_WINDOWS else ["cursor-agent"]
    out.extend(_locate_on_path(names))
    local_bin = Path.home() / ".local" / "bin"
    known = []
    if IS_WINDOWS:
        if local := os.environ.get("LOCALAPPDATA"):
            install = Path(local) / "cursor-agent"
            known.extend([install / "cursor-agent.cmd", install / "agent.cmd"])
        known.extend([local_bin / "cursor-agent.exe", local_bin / "cursor-agent.cmd"])
    else:
        known.extend([local_bin / "cursor-agent", Path("/opt/homebrew/bin/cursor-agent"), Path("/usr/local/bin/cursor-agent")])
    for path in known:
        if path.is_file():
            ok, error = _check_accessible(path)
            out.append(BinaryCandidate(path=str(path), source="known", entry_type=_entry_type_for(path),
                                       accessible=ok, error=error))
    return _dedupe_candidates(out)


def locate_kimi_code(machine_cfg: dict[str, Any]) -> list[BinaryCandidate]:
    out = _locate_from_machine_override("kimi-code", machine_cfg)
    names = ["kimi.exe", "kimi"] if IS_WINDOWS else ["kimi", "kimi.exe"]
    out.extend(_locate_on_path(names))
    home = Path.home()
    directories = [home / ".kimi-code" / "bin", home / ".local" / "bin"]
    if configured := os.environ.get("KIMI_CODE_HOME"):
        directories.insert(0, Path(configured).expanduser() / "bin")
    if not IS_WINDOWS:
        directories.extend([Path("/opt/homebrew/bin"), Path("/usr/local/bin")])
    for directory in dict.fromkeys(directories):
        for name in names:
            path = directory / name
            if path.is_file():
                ok, error = _check_accessible(path)
                out.append(BinaryCandidate(path=str(path), source="known", entry_type=_entry_type_for(path),
                                           accessible=ok, error=error))
    return _dedupe_candidates(out)


def locate_omp(machine_cfg: dict[str, Any]) -> list[BinaryCandidate]:
    out = _locate_from_machine_override("omp", machine_cfg)
    names = ["omp.exe", "omp"] if IS_WINDOWS else ["omp"]
    out.extend(_locate_on_path(names))
    directories = []
    if install := os.environ.get("PI_INSTALL_DIR"):
        directories.append(Path(install).expanduser())
    if IS_WINDOWS and (local := os.environ.get("LOCALAPPDATA")):
        directories.append(Path(local) / "omp")
    directories.append(Path.home() / ".local" / "bin")
    if not IS_WINDOWS:
        directories.extend([Path("/opt/homebrew/bin"), Path("/usr/local/bin")])
    for directory in directories:
        for name in names:
            path = directory / name
            if path.is_file():
                ok, error = _check_accessible(path)
                out.append(BinaryCandidate(path=str(path), source="known", entry_type=_entry_type_for(path),
                                           accessible=ok, error=error))
    return _dedupe_candidates(out)


def locate_deepseek_harness(machine_cfg: dict[str, Any]) -> list[BinaryCandidate]:
    out = _locate_from_machine_override("deepseek-harness", machine_cfg)
    out.extend(_locate_on_path(["dsh", "deepseek-harness"]))

    if IS_WINDOWS:
        for root in _windows_uninstall_locations(r"DeepSeek\s*Harness|dsh"):
            for rel in (
                Path("resources") / "runtime" / "cli" / "bin" / "dsh.cmd",
                Path("resources") / "runtime" / "cli" / "bin" / "dsh.exe",
            ):
                p = root / rel
                if p.exists():
                    ok, err = _check_accessible(p)
                    out.append(
                        BinaryCandidate(
                            path=str(p),
                            source="registry",
                            entry_type=_entry_type_for(p),
                            accessible=ok,
                            error=err,
                        )
                    )
        local_app = os.environ.get("LOCALAPPDATA")
        if local_app:
            for rel in (
                Path(local_app) / "Programs" / "deepseek-harness" / "resources" / "runtime" / "cli" / "bin" / "dsh.cmd",
                Path(local_app) / "Programs" / "DeepSeek Harness" / "resources" / "runtime" / "cli" / "bin" / "dsh.cmd",
            ):
                if rel.exists():
                    ok, err = _check_accessible(rel)
                    out.append(
                        BinaryCandidate(
                            path=str(rel),
                            source="known",
                            entry_type="cmd",
                            accessible=ok,
                            error=err,
                        )
                    )
    elif IS_MACOS:
        for p in (
            Path("/Applications/DeepSeek Harness.app/Contents/Resources/runtime/cli/bin/dsh"),
            Path("/opt/homebrew/bin/dsh"),
            Path.home() / ".local" / "bin" / "dsh",
        ):
            if p.exists():
                ok, err = _check_accessible(p)
                out.append(
                    BinaryCandidate(
                        path=str(p),
                        source="known",
                        entry_type="script",
                        accessible=ok,
                        error=err,
                    )
                )
    else:
        for p in (
            Path.home() / ".local" / "bin" / "dsh",
            Path("/usr/local/bin/dsh"),
            Path("/opt/deepseek-harness/resources/runtime/cli/bin/dsh"),
        ):
            if p.exists():
                ok, err = _check_accessible(p)
                out.append(
                    BinaryCandidate(
                        path=str(p),
                        source="known",
                        entry_type="script",
                        accessible=ok,
                        error=err,
                    )
                )

    return _dedupe_candidates(out)


def parse_dsh_cmd_direct_launch(dsh_cmd_path: Path) -> tuple[list[str], dict[str, str]] | None:
    """Parse `dsh.cmd` to bypass `cmd.exe` and invoke the underlying Electron/Node binary directly.

    Handles the standard layout:
      set "ELECTRON_RUN_AS_NODE=1"
      "%~dp0..\\..\\..\\..\\DeepSeek Harness.exe" --expose-internals "%~dp0...\\cli.js" %*
    """
    if not dsh_cmd_path.exists() or dsh_cmd_path.suffix.lower() not in (".cmd", ".bat"):
        return None
    try:
        text = dsh_cmd_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None

    env_overrides: dict[str, str] = {}
    for m in re.finditer(r'^\s*set\s+"?([A-Za-z_][A-Za-z0-9_]*)=([^"\r\n]*)"?\s*$', text, re.MULTILINE | re.IGNORECASE):
        env_overrides[m.group(1)] = m.group(2)

    base_dir = str(dsh_cmd_path.parent) + os.sep
    # Look for a line containing %~dp0 and %*
    for line in text.splitlines():
        if "%*" not in line or "%~dp0" not in line:
            continue
        expanded = line.replace("%~dp0", base_dir).replace("%*", "").strip()
        # Tokenize quoted and unquoted segments
        tokens = [
            t[0] or t[1]
            for t in re.findall(r'"([^"]+)"|(\S+)', expanded)
            if (t[0] or t[1])
        ]
        if not tokens:
            continue
        exe_path = Path(tokens[0]).resolve()
        if not exe_path.exists():
            continue
        resolved_argv = [str(exe_path)]
        for tok in tokens[1:]:
            if os.sep in tok or tok.endswith(".js"):
                candidate = Path(tok)
                if candidate.exists() or "app.asar" in tok:
                    resolved_argv.append(str(candidate.resolve()) if candidate.exists() else os.path.normpath(tok))
                else:
                    resolved_argv.append(tok)
            else:
                resolved_argv.append(tok)
        return resolved_argv, env_overrides
    return None


def locate_custom_cli(command: str) -> list[BinaryCandidate]:
    p = Path(command).expanduser()
    if p.is_absolute() or os.sep in command:
        ok, err = _check_accessible(p)
        return [
            BinaryCandidate(
                path=str(p),
                source="user_config",
                entry_type=_entry_type_for(p),
                accessible=ok,
                error=err,
            )
        ]
    return _locate_on_path([command])
