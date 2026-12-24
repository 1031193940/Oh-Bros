"""Baseline verification cache, trusted check runner & test-case failure parser.

Failure formats: pytest (parametrized ids with spaces, collection errors), cargo test, jest / vitest, go test.

Trust properties of `run_trusted_check_command`:
- quote-preserving, fail-fast shell invocation (`build_shell_invocation`);
- isolated env: no inherited PYTHONPATH / VIRTUAL_ENV / main-repo venv on PATH, worktree `.venv` activated,
  bytecode routed to a fresh per-run `PYTHONPYCACHEPREFIX` outside the worktree (no `__pycache__` litter,
  planted `.pyc` files are ignored);
- ONLY allowlisted `.env` vars injected, with redaction of every secret encoding in the output;
- the timeout is enforced on the whole process tree (Job Object / process group): `subprocess.run(timeout=)`
  cannot do that on Windows, where a grandchild holding the pipes keeps it blocked indefinitely.

Baseline cache key = (repo, base identity, check id + command/mode/allowlist/env-digest/platform/lockfile
digest + schema version). Git base
identity is the commit, and a baseline is only *computed* on a tree that is content-identical to it (a
`carry_diff` patch applied first would otherwise be cached as "preexisting" breakage). Non-Git identity is a
content fingerprint of the tree. Timeouts and launch failures are never cached.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import secrets
import shlex
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager, nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any

from oh_bros.runtime_primitives import IS_WINDOWS, ManagedProcess, spawn_managed_process
from oh_bros.workspace.snapshot_evidence import ENV_MANAGED_DIRS, tree_fingerprint as _snapshot_tree_fingerprint
from oh_bros.check_rules import (
    _command_basename,
    _effective_command_tokens,
    _tokenize_command_spans,
    _top_level_segments,
    resolve_check_mode,
)
from oh_bros.contracts import AcceptanceCriterion, ProjectContract
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.isolation import _is_excluded, _normalize_excludes, _run_git, is_reparse_or_symlink
from oh_bros.workspace.perforce import _run_p4, detect_p4_workspace, parse_ztag_records
from oh_bros.workspace.hydrate import (
    ENV_SELECTION_KEYS,
    MIN_REDACT_LEN,
    build_isolated_env,
    build_shell_invocation,
    is_path_within,
    load_allowed_verification_env,
    prune_empty_parents,
    redact_secret_values,
    remove_entry,
    resolve_inside,
)

TIMEOUT_EXIT_CODE = 124
TIMEOUT_CASE = "<timeout>"
BASELINE_CACHE_VERSION = "v4"
BASELINE_LOCKFILES = ("uv.lock", "pyproject.toml", "package-lock.json", "Cargo.lock", "go.sum")
_HMAC_KEY_LOCK = threading.Lock()
_HMAC_KEY_CACHE: dict[str, bytes] = {}
_HMAC_KEY_FALLBACK: bytes | None = None
DEFAULT_CHECK_TIMEOUT_S = 600.0
LAUNCH_FAILURE_EXIT_CODES = frozenset({126, 127, 9009})
_LAUNCH_FAILURE_MARKERS = (
    "is not recognized as an internal or external command",
    "不是内部或外部命令",
)
# Hydration-managed trees: never fingerprinted, never "cleaned" (their churn is not candidate evidence).
_SAVE_BUDGET_BYTES = 64 * 1024 * 1024

# ── Failed test-case parsing ────────────────────────────────────────────────

_ANSI_CSI_RE = re.compile(r"\x1b\[[0-9:;<=>?]*[ -/]*[@-~]")
_PYTEST_LINE_RE = re.compile(r"^(?P<kind>FAILED|ERROR)\s+(?P<rest>\S.*?)\s*$", re.MULTILINE)
_CARGO_FAIL_RE = re.compile(r"^test\s+(?P<id>\S.*?)\s+\.\.\.\s+FAILED\s*$", re.MULTILINE)
_JS_FAIL_RE = re.compile(r"^\s*(?P<mark>FAIL|✕|×)\s+(?P<id>\S.*?)\s*$", re.MULTILINE)
_GO_FAIL_RE = re.compile(r"^\s*--- FAIL:\s+(?P<id>\S+)", re.MULTILINE)
_PAREN_DURATION_RE = re.compile(r"\s+\(\s*\d+(?:\.\d+)?\s*(?:ms|s|m)\s*\)$")
_BARE_DURATION_RE = re.compile(r"\s+\d+(?:\.\d+)?(?:ms|s)$")
_TAB_DURATION_RE = re.compile(r"\t+\S*\d(?:ms|s)$")


def _split_pytest_nodeid(rest: str) -> str:
    """Node id ends at the first ` - ` outside `[...]` (parametrize ids may contain spaces and dashes)."""
    depth = 0
    for i, ch in enumerate(rest):
        if ch == "[":
            depth += 1
        elif ch == "]":
            depth = max(0, depth - 1)
        elif depth == 0 and rest.startswith(" - ", i):
            return rest[:i].strip()
    return rest.strip()


def _cwd_prefixes(cwd: Path | None) -> tuple[str, ...]:
    if cwd is None:
        return ()
    prefixes: set[str] = set()
    for variant in (str(cwd), os.path.abspath(cwd), os.path.realpath(cwd)):
        p = variant.replace("\\", "/").rstrip("/") + "/"
        prefixes.add(p.lower() if IS_WINDOWS else p)
    return tuple(sorted(prefixes, key=len, reverse=True))


def _normalize_case_id(raw: str, prefixes: tuple[str, ...]) -> str:
    s = raw.strip().replace("\\", "/")
    folded = s.lower() if IS_WINDOWS else s
    for pref in prefixes:
        if folded.startswith(pref):
            s = s[len(pref) :]
            break
    while s.startswith("./"):
        s = s[2:]
    return s or raw.strip()


def parse_failed_test_cases(output: str, *, cwd: Path | None = None) -> list[str]:
    """Extract canonical failed test identifiers from common test runner outputs.

    Ids are normalized (`\\` -> `/`, worktree-absolute prefixes and runner durations stripped) so that a
    baseline cached from one worktree matches the same failure observed in another.
    """
    text = _ANSI_CSI_RE.sub("", output or "")
    prefixes = _cwd_prefixes(cwd)
    found: list[str] = []
    seen: set[str] = set()

    def _add(item: str) -> None:
        norm = _normalize_case_id(item, prefixes)
        if norm and norm not in seen:
            seen.add(norm)
            found.append(norm)

    for m in _PYTEST_LINE_RE.finditer(text):
        nodeid = _split_pytest_nodeid(m.group("rest"))
        if "::" in nodeid:
            _add(nodeid)
        elif m.group("kind") == "ERROR" and " " not in nodeid and nodeid.replace("\\", "/").endswith(".py"):
            _add(nodeid)  # collection error of a whole module (`ERROR tests/test_x.py`)
    for m in _CARGO_FAIL_RE.finditer(text):
        _add(m.group("id"))
    for m in _JS_FAIL_RE.finditer(text):
        ident = m.group("id")
        if m.group("mark") == "×":
            ident = _BARE_DURATION_RE.sub("", ident)  # vitest: `× suite > name 3ms`
        ident = _TAB_DURATION_RE.sub("", _PAREN_DURATION_RE.sub("", ident))  # jest `(5 ms)` / go `\t0.01s`
        _add(ident)
    for m in _GO_FAIL_RE.finditer(text):
        _add(m.group("id"))
    return found


def is_launch_failure(exit_code: int, output: str) -> bool:
    """Best-effort: the command itself could not be started (missing executable / bad quoting)."""
    if exit_code in LAUNCH_FAILURE_EXIT_CODES:
        return True
    return exit_code != 0 and any(marker in (output or "") for marker in _LAUNCH_FAILURE_MARKERS)


# ── Trusted check execution ─────────────────────────────────────────────────


def _resolve_timeout(timeout_s: float | None) -> float:
    if timeout_s is not None and timeout_s > 0:
        return float(timeout_s)
    raw = os.environ.get("OH_BROS_CHECK_TIMEOUT_S", "").strip()
    try:
        val = float(raw) if raw else DEFAULT_CHECK_TIMEOUT_S
    except ValueError:
        val = DEFAULT_CHECK_TIMEOUT_S
    return val if val > 0 else DEFAULT_CHECK_TIMEOUT_S


def _drain(stream: IO[bytes] | None, sink: list[bytes]) -> None:
    if stream is None:
        return
    try:
        for block in iter(lambda: stream.read(65536), b""):
            sink.append(block)
    except (OSError, ValueError):
        pass


def _kill_lingering(mp: ManagedProcess) -> None:
    """Reap descendants that outlived the shell and still hold our pipes."""
    if sys.platform == "win32":
        mp.terminate_tree()  # closes the KILL_ON_JOB_CLOSE job even when the root already exited
        return
    try:
        os.killpg(mp.popen.pid, signal.SIGKILL)  # session leader pid == process group id
    except (OSError, AttributeError):
        pass


def check_remaining(deadline: float | None, cancel: threading.Event | None, limit: float) -> float:
    if cancel is not None and cancel.is_set():
        return 0.0
    return limit if deadline is None else min(limit, max(0.0, deadline - time.monotonic()))


def _run_shell_with_tree_timeout(
    cmd: str, *, cwd: Path, env: dict[str, str], timeout_s: float,
    deadline: float | None = None, cancel: threading.Event | None = None,
) -> tuple[int, str, bool]:
    # stderr is merged into stdout at the pipe: the output keeps real chronological order, so the
    # excerpt tail is the runner's summary whether it reports on stdout (pytest) or stderr (jest).
    argv = build_shell_invocation(cmd)
    deadline = min(time.monotonic() + timeout_s, deadline if deadline is not None else float("inf"))
    if check_remaining(deadline, cancel, timeout_s) <= 0:
        return TIMEOUT_EXIT_CODE, "", True
    mp = spawn_managed_process(
        argv,
        cwd=cwd,
        env=env,
        stdout_target=subprocess.PIPE,
        stderr_target=subprocess.STDOUT,
    )
    chunks: list[bytes] = []
    reader = threading.Thread(target=_drain, args=(mp.popen.stdout, chunks), daemon=True)
    reader.start()
    while (remaining := check_remaining(deadline, cancel, timeout_s)) > 0:
        try:
            mp.popen.wait(timeout=min(remaining, 0.1) if cancel is not None else remaining)
            break
        except subprocess.TimeoutExpired:
            if cancel is None or remaining <= 0.1:
                deadline = time.monotonic()
                break
    # A shell may exit before a child holding stdout. Keep cancellation live during drain.
    drain_end = min(deadline, time.monotonic() + 5.0)
    while reader.is_alive() and (remaining := check_remaining(drain_end, cancel, 5.0)) > 0:
        reader.join(timeout=min(remaining, 0.1) if cancel is not None else remaining)
    timed_out = check_remaining(deadline, cancel, timeout_s) <= 0
    if timed_out:
        mp.terminate_tree(grace_s=0.1)
    elif reader.is_alive():  # a descendant outlived the shell and still holds the pipe
        _kill_lingering(mp)
    reader.join(timeout=0.5 if timed_out else 5.0)
    mp.close()
    rc = mp.popen.returncode if mp.popen.returncode is not None else -1
    return rc, b"".join(chunks).decode("utf-8", errors="replace").strip(), timed_out


def _set_env_ci(env: dict[str, str], updates: Mapping[str, str]) -> None:
    """Set env vars with Windows case-insensitive override semantics (slot isolation must win)."""
    for key, value in updates.items():
        if os.name == "nt":
            folded = key.casefold()
            for existing in [name for name in env if name.casefold() == folded]:
                env.pop(existing, None)
        env[key] = str(value)


def _env_contains(env: Mapping[str, str], name: str) -> bool:
    if name in env:
        return True
    if os.name == "nt":
        folded = name.casefold()
        return any(candidate.casefold() == folded for candidate in env)
    return False


def _env_get(env: Mapping[str, str], name: str) -> str | None:
    if name in env:
        return env[name]
    if os.name == "nt":
        folded = name.casefold()
        for candidate, value in env.items():
            if candidate.casefold() == folded:
                return value
    return None


def _env_allowed(name: str, allowed: set[str], allowed_folded: set[str] | None = None) -> bool:
    if name in allowed:
        return True
    if os.name == "nt":
        return name.casefold() in (allowed_folded or {candidate.casefold() for candidate in allowed})
    return False


_SHORT_KEY_VALUE_REDACTION = "[REDACTED]"


def _redact_short_key_value_secrets(
    text: str, pairs: Iterable[tuple[str, str]]
) -> str:
    """Redact short (< `MIN_REDACT_LEN`) secrets ONLY in explicit ``KEY=VALUE`` occurrences.

    Generic substring masking of a 1-3 char value (``PIN=731``) would corrupt unrelated output
    (line numbers, counters), so short values are masked only when they are clearly the value of an
    allowlisted key. Long values keep the existing generic substring redaction.
    """
    if not text:
        return text
    for key, value in pairs:
        if not key or not value or len(value) >= MIN_REDACT_LEN:
            continue
        pattern = re.compile(
            rf"(?<![A-Za-z0-9_])(?P<key>[\"']?{re.escape(key)}[\"']?\s*[:=]\s*)"
            rf"(?P<quote>[\"']?)(?P<value>{re.escape(value)})(?P=quote)(?![A-Za-z0-9_.-])",
            re.IGNORECASE,
        )

        def _replace(match: re.Match[str]) -> str:
            quote = match.group("quote")
            return f"{match.group('key')}{quote}{_SHORT_KEY_VALUE_REDACTION}{quote}"

        text = pattern.sub(_replace, text)
    return text


def is_pytest_command(cmd: str) -> bool:
    """Recognize pytest and python -m pytest, including package runners and command chains."""
    for _, segment in _top_level_segments(cmd):
        tokens = _effective_command_tokens(segment)
        if tokens and _command_basename(tokens[0]) in ("pytest", "py.test"):
            return True
    return False


_DIRECT_PYTEST = re.compile(
    r"^\s*(?:uv(?:\.exe)?\s+run\s+(?:(?:--frozen|--locked|--extra(?:=|\s+)dev)\s+)*)?"
    r"(?:(?:python(?:3(?:\.\d+)?)?|py)(?:\.exe)?\s+-m\s+)?(?:pytest|py\.test)(?:\.exe)?(?=\s|$)"
)


def build_pytest_slot_env(
    cmd: str, slot_dir: Path | str, base_env: dict[str, str], *, cwd: Path | None = None,
) -> tuple[dict[str, str], bool]:
    """Only direct pytest with cache-independent options may use a parallel slot."""
    match = _DIRECT_PYTEST.match(cmd)
    opts = _env_get(base_env, "PYTEST_ADDOPTS") or ""
    path = str(slot_dir).replace("\\", "/")
    if (not match or re.search(r"[&|;<>\x60$%^!()\r\n]", cmd) or _env_get(base_env, "PYTEST_PLUGINS")
            or not re.match(r"^(?:[a-zA-Z]:)?/", path) or re.search(r'["\r\n\x00]', path)):
        return base_env, False
    try:
        # Inspect options only. The shell receives the exact original command.
        tail = cmd[match.end():]
        if IS_WINDOWS and (tail.count('"') % 2 or "'" in tail):
            return base_env, False
        args = shlex.split(opts)
        if "--" in args:
            return base_env, False
        args.extend([t for t, _, _ in _tokenize_command_spans(tail)] if IS_WINDOWS else shlex.split(tail))
        for name in ("pytest.ini", ".pytest.ini", "pytest.toml", ".pytest.toml", "tox.ini", "setup.cfg",
                     "pyproject.toml", "conftest.py"):
            config = (cwd or Path.cwd()) / name
            if config.exists() and (is_reparse_or_symlink(config) or re.search(
                r"(?i)\b(?:cache_dir|addopts|required_plugins|pytest_plugins|cache|cacheprovider)\b",
                config.read_text(encoding="utf-8")
            )):
                return base_env, False
    except (OSError, ValueError):
        return base_env, False
    disabled = False
    for index, arg in enumerate(args):
        if arg == "-pno:cacheprovider" or (arg == "-p" and args[index+1:index+2] == ["no:cacheprovider"]):
            disabled = True
        elif arg.startswith(("-p", "-c", "-o", "@", "--override-ini", "--config-file", "--rootdir",
                             "--cache", "--lf", "--ff", "--nf", "--failed-first", "--last-failed",
                             "--new-first", "--stepwise", "--sw")):
            return base_env, False
    if disabled:
        return base_env, True
    env = base_env.copy()
    value = f"cache_dir={path}"
    if any(c.isspace() for c in path) or "'" in path:
        value = f'"{value}"'
    _set_env_ci(env, {"PYTEST_ADDOPTS": " ".join(filter(None, (opts, f"-o {value}")))})
    return env, True


def _install_pytest_observer(env: dict[str, str], directory: Path) -> Path:
    # Preserve the exact command, the project's own plugins and its import roots.
    name = "_oh_bros_cases_" + secrets.token_hex(8)
    module = directory / f"{name}.py"
    shutil.copyfile(Path(__file__).with_name("_pytest_cases.py"), module)
    path = _env_get(env, "PYTHONPATH") or ""
    plugins = _env_get(env, "PYTEST_PLUGINS") or ""
    _set_env_ci(env, {
        "PYTHONPATH": os.pathsep.join(filter(None, (str(directory), path))),
        "PYTEST_PLUGINS": ",".join(filter(None, (plugins, name))),
    })
    return module.with_suffix(".jsonl")


def _read_pytest_cases(report: Path, pytest_session: dict[str, Any] | None = None) -> dict[str, set[str]]:
    """Keep every outcome, including multiple sessions selecting the same node ID."""
    cases: dict[str, set[str]] = {}
    if pytest_session is not None:
        pytest_session.clear()
    try:
        lines = report.read_text(encoding="utf-8").splitlines()
        for index, line in enumerate(lines, start=1):
            session = json.loads(line)
            pairs = session.get("cases") if isinstance(session, dict) else session
            if isinstance(session, dict) and "cases" not in session:
                phases = session.get("phase_outcomes")
                if not isinstance(phases, dict) or not all(isinstance(p, dict) for p in phases.values()):
                    return {}
                pairs = [[node, status] for node, outcomes in phases.items() for phase, status in outcomes.items()
                         if phase == "call" or status != "passed"]
            if not isinstance(pairs, list):
                return {}
            for pair in pairs:
                if not isinstance(pair, list) or len(pair) != 2:
                    return {}
                case, status = pair
                if not isinstance(case, str) or not isinstance(status, str):
                    return {}
                # A later invocation may select the same node under different flags. Keep
                # the first ID stable when an initial failure short-circuits an && chain.
                key = case if index == 1 else f"[pytest {index}] {case}"
                cases.setdefault(key, set()).add(status)
            # A command chain cannot witness a single independent pytest invocation.
            if pytest_session is not None and len(lines) == 1 and isinstance(session, dict):
                pytest_session.update(session)
    except (OSError, TypeError, ValueError):
        return {}
    return cases


def run_trusted_check_command(
    cmd: str,
    *,
    cwd: Path,
    project_root: Path,
    env_allowlist: list[str],
    extra_env: dict[str, str] | None = None,
    timeout_s: float | None = None,
    deadline: float | None = None,
    cancel: threading.Event | None = None,
    pytest_passed_cases: set[str] | None = None,
    pytest_differential: bool = False,
    pytest_session: dict[str, Any] | None = None,
    slot_cache_dir: Path | None = None,
) -> tuple[int, str, list[str]]:
    """Run a verification command in an isolated env with ONLY allowlisted `.env` vars and redaction.

    Returns `(exit_code, redacted_output, failed_case_ids)`. On timeout the whole process tree is killed
    and `(124, output + notice, ["<timeout>"])` is returned. `timeout_s=None` -> `OH_BROS_CHECK_TIMEOUT_S`
    or 600s.
    """
    if pytest_session is not None:
        pytest_session.clear()
    timeout = check_remaining(deadline, cancel, _resolve_timeout(timeout_s))
    if timeout <= 0:
        return TIMEOUT_EXIT_CODE, "Verification cancelled or deadline expired before launch.", [TIMEOUT_CASE]
    injected = load_allowed_verification_env(project_root, env_allowlist)
    allowed = set(env_allowlist)
    allowed_folded = {name.casefold() for name in allowed} if os.name == "nt" else set()
    # Effective secret table for redaction.  It must retain EVERY value that could leak, not just the
    # winning value for a key name: the original `.env` token (overridden by a slot), the overriding
    # `extra_env` token, and inherited `os.environ` tokens for allowlisted names.  Values are stored
    # under synthetic unique keys so one source never overwrites another.
    redaction_values: list[str] = []
    seen_redaction: set[str] = set()
    redaction_pairs: list[tuple[str, str]] = []

    def _add_redaction(value: str | None, key: str | None = None) -> None:
        if not value:
            return
        if key:
            redaction_pairs.append((key, value))
        if value not in seen_redaction:
            seen_redaction.add(value)
            redaction_values.append(value)

    for key, value in injected.items():
        _add_redaction(value, key)
    if extra_env:
        for key, value in extra_env.items():
            if _env_contains(injected, key) or _env_allowed(key, allowed, allowed_folded):
                _add_redaction(value, key)
    for name in env_allowlist:
        if name in ENV_SELECTION_KEYS or name.upper() in ENV_SELECTION_KEYS or name == "PYTHONDONTWRITEBYTECODE":
            continue
        _add_redaction(_env_get(os.environ, name), name)
    redaction_env = {f"secret_{index}": value for index, value in enumerate(redaction_values)}

    def _redact(text: str) -> str:
        return _redact_short_key_value_secrets(
            redact_secret_values(text, redaction_env), redaction_pairs
        )

    pyc_dir = Path(tempfile.mkdtemp(prefix="ohbros-pyc-"))
    try:
        env = build_isolated_env(work_dir=cwd, project_root=project_root, pycache_prefix=pyc_dir)
        _set_env_ci(env, {"PYTHONUTF8": "1"})
        _set_env_ci(env, injected)
        if extra_env:
            # Per-slot isolation vars (TMPDIR/TEMP/TMP/COVERAGE_FILE/...) MUST win over a project
            # `.env`, otherwise parallel slots would share cache/temp/coverage state.
            _set_env_ci(env, extra_env)
        parallel = True
        if slot_cache_dir is not None:
            env, parallel = build_pytest_slot_env(cmd, slot_cache_dir, env, cwd=cwd)
        observe_cases = pytest_passed_cases is not None or pytest_differential
        if pytest_session is not None:
            _set_env_ci(env, {"OH_BROS_PYTEST_SESSION": "1"})
        report = _install_pytest_observer(env, pyc_dir) if observe_cases or pytest_session is not None else None
        try:
            if not parallel:
                deadline = time.monotonic() + check_remaining(deadline, cancel, timeout)
            with (nullcontext() if parallel else _baseline_lock(
                resolve_paths().data_dir / "workspace_locks" / "pytest-serial.sqlite", timeout_s=timeout,
            )):
                rc, raw, timed_out = _run_shell_with_tree_timeout(
                    cmd, cwd=cwd, env=env, timeout_s=timeout, deadline=deadline, cancel=cancel,
                )
            cases = _read_pytest_cases(report, pytest_session) if report is not None and not timed_out else {}
        except sqlite3.OperationalError as exc:
            if exc.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                raise
            return TIMEOUT_EXIT_CODE, "Verification timed out waiting for serial slot.", [TIMEOUT_CASE]
        except OSError as exc:
            return 127, _redact(f"Failed to launch verification check: {exc}"), []
    finally:
        shutil.rmtree(pyc_dir, ignore_errors=True)

    safe_out = _redact(raw)
    if timed_out:
        notice = f"Verification check timed out after {timeout:.0f}s (process tree killed)."
        if cancel is not None and cancel.is_set():
            notice = "Verification check cancelled (process tree killed)."
        return TIMEOUT_EXIT_CODE, f"{safe_out}\n{notice}".strip(), [TIMEOUT_CASE]
    if observe_cases:
        # Differential checks must also catch fixture errors. Only real call failures can
        # establish a red baseline, and every observation of a fixed case must be a pass.
        if pytest_passed_cases is not None:
            pytest_passed_cases.update(_redact(case) for case, statuses in cases.items() if statuses == {"passed"})
        return rc, safe_out, [
            _redact(case) for case, statuses in cases.items()
            if "failed" in statuses or (pytest_differential and "error" in statuses)
        ]
    return rc, safe_out, parse_failed_test_cases(safe_out, cwd=cwd)


# ── Workspace hygiene: undo artifacts created by Hub-run checks ─────────────


def _walk_stats(root: Path) -> dict[str, tuple[int, int]]:
    """`rel -> (size, mtime_ns)` for regular files, skipping links and hydration-managed trees."""
    out: dict[str, tuple[int, int]] = {}
    if not root.exists():
        return out
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dp = Path(dirpath)
        for d in list(dirnames):
            if d in ENV_MANAGED_DIRS or is_reparse_or_symlink(dp / d):
                dirnames.remove(d)
        for f in filenames:
            full = dp / f
            if is_reparse_or_symlink(full):
                continue
            try:
                st = full.stat()
            except OSError:
                continue
            out[full.relative_to(root).as_posix()] = (st.st_size, st.st_mtime_ns)
    return out


def _is_git_toplevel(root: Path) -> bool:
    res = _run_git(root, ["rev-parse", "--show-toplevel"])
    if res.returncode != 0 or not res.stdout.strip():
        return False
    top = res.stdout.strip()
    return is_path_within(root, top) and is_path_within(top, root)


def _git_status_entries(root: Path) -> dict[str, str] | None:
    res = _run_git(root, ["status", "--porcelain=v1", "-z", "-uall", "--no-renames"])
    if res.returncode != 0:
        return None
    entries: dict[str, str] = {}
    for item in (res.stdout or "").split("\0"):
        if len(item) > 3:
            entries[item[3:]] = item[:2]
    return entries


@dataclass
class TreeState:
    """Snapshot of a work tree taken right before Hub-run checks touch it."""

    root: Path
    git: bool
    entries: dict[str, str] = field(default_factory=dict)  # git: rel -> porcelain XY
    saved: dict[str, bytes | None] = field(default_factory=dict)  # git: pre-run bytes of changed paths
    stats: dict[str, tuple[int, int]] = field(default_factory=dict)  # non-git: rel -> (size, mtime_ns)


def capture_tree_state(root: Path) -> TreeState:
    if _is_git_toplevel(root):
        entries = _git_status_entries(root)
        if entries is not None:
            saved: dict[str, bytes | None] = {}
            budget = _SAVE_BUDGET_BYTES
            for rel in entries:
                p = resolve_inside(root, rel)
                if p is None:
                    continue
                if not os.path.lexists(p):
                    saved[rel] = None
                elif p.is_file() and not is_reparse_or_symlink(p):
                    size = p.stat().st_size
                    if size <= budget:
                        saved[rel] = p.read_bytes()
                        budget -= size
            return TreeState(root=root, git=True, entries=entries, saved=saved)
    return TreeState(root=root, git=False, stats=_walk_stats(root))


def _write_back(root: Path, rel: str, data: bytes | None) -> bool:
    p = resolve_inside(root, rel)
    if p is None:
        return False
    try:
        if data is None:
            if os.path.lexists(p):
                remove_entry(p)
                prune_empty_parents(p, root)
            return True
        if os.path.lexists(p) and (is_reparse_or_symlink(p) or p.is_dir()):
            remove_entry(p)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
        return True
    except OSError:
        return False


def _current_bytes(root: Path, rel: str) -> bytes | None:
    p = resolve_inside(root, rel)
    if p is None or not os.path.lexists(p) or not p.is_file() or is_reparse_or_symlink(p):
        return None
    try:
        return p.read_bytes()
    except OSError:
        return None


def restore_tree_state(state: TreeState) -> tuple[list[str], list[str]]:
    """Remove files the checks created and undo edits they made. Returns `(cleaned, unrestorable)`."""
    root = state.root
    cleaned: list[str] = []
    unrestorable: list[str] = []
    if state.git:
        now = _git_status_entries(root)
        if now is None:
            return cleaned, ["<git status failed>"]
        to_checkout: list[str] = []
        for rel, xy in now.items():
            if rel in state.entries:
                if rel in state.saved and _current_bytes(root, rel) != state.saved[rel]:
                    (cleaned if _write_back(root, rel, state.saved[rel]) else unrestorable).append(rel)
                elif rel not in state.saved and xy != state.entries[rel]:
                    unrestorable.append(rel)
                continue
            if xy == "??":
                p = resolve_inside(root, rel)
                if p is not None and os.path.lexists(p):
                    try:
                        remove_entry(p)
                        prune_empty_parents(p, root)
                        cleaned.append(rel)
                    except OSError:
                        unrestorable.append(rel)
            else:
                to_checkout.append(rel)  # tracked file that was pristine before the checks
        for rel in state.entries:
            if rel not in now and rel in state.saved:  # a check reverted a worker change: put it back
                (cleaned if _write_back(root, rel, state.saved[rel]) else unrestorable).append(rel)
        for i in range(0, len(to_checkout), 64):
            chunk = to_checkout[i : i + 64]
            res = _run_git(root, ["--literal-pathspecs", "checkout", "-q", "--", *chunk])
            (cleaned if res.returncode == 0 else unrestorable).extend(chunk)
        return sorted(cleaned), sorted(unrestorable)

    now_stats = _walk_stats(root)
    for rel in sorted(set(now_stats) - set(state.stats)):
        p = resolve_inside(root, rel)
        if p is None:
            continue
        try:
            remove_entry(p)
            prune_empty_parents(p, root)
            cleaned.append(rel)
        except OSError:
            unrestorable.append(rel)
    unrestorable.extend(rel for rel, st in state.stats.items() if now_stats.get(rel) != st)
    return sorted(cleaned), sorted(unrestorable)


# ── Baseline cache ──────────────────────────────────────────────────────────


def _get_baseline_env_hmac_key() -> bytes:
    """Return a lazily persisted local 32-byte HMAC key scoped to `resolve_paths().data_dir`."""
    global _HMAC_KEY_FALLBACK
    data_dir = resolve_paths().data_dir
    cache_key = os.path.normcase(os.path.abspath(str(data_dir)))
    with _HMAC_KEY_LOCK:
        cached = _HMAC_KEY_CACHE.get(cache_key)
        if cached is not None:
            return cached
        key_path = data_dir / ".baseline_hmac_key"
        try:
            existing = key_path.read_bytes()
            if len(existing) == 32:
                _HMAC_KEY_CACHE[cache_key] = existing
                return existing
        except OSError:
            pass
        key = secrets.token_bytes(32)
        tmp_path = data_dir / f".baseline_hmac_key.{os.getpid()}.{secrets.token_hex(6)}.tmp"
        lock_file = data_dir / "workspace_locks" / "baseline-hmac-key.sqlite"
        try:
            data_dir.mkdir(parents=True, exist_ok=True)
            with _baseline_lock(lock_file, timeout_s=30.0):
                try:
                    existing = key_path.read_bytes()
                    if len(existing) == 32:
                        _HMAC_KEY_CACHE[cache_key] = existing
                        return existing
                except FileNotFoundError:
                    pass
                # Write all 32 bytes to a private temp file, fsync, then atomically replace under the
                # cross-process SQLite mutex: zero 0-byte window, zero dual-publisher race, and
                # automatically repairs any corrupt/0-byte leftover key file.
                flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
                fd = os.open(str(tmp_path), flags, 0o600)
                try:
                    view = memoryview(key)
                    written = 0
                    while written < len(view):
                        n = os.write(fd, view[written:])
                        if n <= 0:
                            raise OSError("Short write while persisting .baseline_hmac_key")
                        written += n
                    os.fsync(fd)
                finally:
                    os.close(fd)
                if not IS_WINDOWS:
                    try:
                        os.chmod(tmp_path, 0o600)
                    except OSError:
                        pass
                os.replace(str(tmp_path), str(key_path))
                _HMAC_KEY_CACHE[cache_key] = key
                return key
        except (OSError, sqlite3.Error):
            if _HMAC_KEY_FALLBACK is None:
                _HMAC_KEY_FALLBACK = secrets.token_bytes(32)
            _HMAC_KEY_CACHE[cache_key] = _HMAC_KEY_FALLBACK
            return _HMAC_KEY_FALLBACK
        finally:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass


def effective_allowlist_env(
    project_root: Path,
    env_allowlist: list[str],
    extra_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Compute effective allowlisted env values matching `run_trusted_check_command` precedence:
    inherited `os.environ` (minus `ENV_SELECTION_KEYS` & `PYTHONDONTWRITEBYTECODE`; `PYTHONUTF8="1"`)
    < `<project_root>/.env` allowlisted values < `extra_env` (per-slot isolation always wins)."""
    if not env_allowlist:
        return {}
    allowed = set(env_allowlist)
    allowed_folded = {name.casefold() for name in allowed} if os.name == "nt" else set()
    eff: dict[str, str] = {}
    for name in env_allowlist:
        if name == "PYTHONUTF8":
            _set_env_ci(eff, {name: "1"})
            continue
        if name in ENV_SELECTION_KEYS or name.upper() in ENV_SELECTION_KEYS or name == "PYTHONDONTWRITEBYTECODE":
            continue
        val = os.environ.get(name)
        if val is not None:
            _set_env_ci(eff, {name: val})
    injected = load_allowed_verification_env(project_root, env_allowlist)
    _set_env_ci(eff, injected)
    if extra_env:
        _set_env_ci(
            eff,
            {
                key: value
                for key, value in extra_env.items()
                if _env_allowed(key, allowed, allowed_folded)
            },
        )
    return eff


def _effective_env_digest(allowlist: list[str], effective_env: Mapping[str, str] | None) -> str:
    """Keyed HMAC digest of the allowlisted env values (raw secret values never appear in the key)."""
    mac = hmac.new(_get_baseline_env_hmac_key(), digestmod=hashlib.sha256)
    env = effective_env or {}
    for name in allowlist:
        value = _env_get(env, name)
        mac.update(name.encode("utf-8", errors="replace"))
        mac.update(b"\0")
        mac.update(("<unset>" if value is None else str(value)).encode("utf-8", errors="replace"))
        mac.update(b"\0")
    return mac.hexdigest()[:16]


def _lockfile_fingerprint(project_root: Path | None) -> str:
    """Content fingerprint of the dependency lockfiles present in `project_root` (presence-sensitive)."""
    if project_root is None:
        return ""
    hasher = hashlib.sha256()
    found = False
    for name in BASELINE_LOCKFILES:
        candidate = project_root / name
        try:
            if not candidate.is_file():
                continue
            found = True
            digest = hashlib.sha256(candidate.read_bytes()).hexdigest()
        except OSError:
            found = True
            digest = "<unreadable>"
        hasher.update(name.encode("utf-8") + b"\0" + digest.encode("ascii") + b"\n")
    return hasher.hexdigest()[:16] if found else ""


def compute_frozen_dir_digest(freeze_dir: Path | None) -> str:
    """Deterministic SHA-256[:16] over sorted relative paths + file bytes in `freeze_dir` ("" if absent/empty)."""
    if freeze_dir is None or not freeze_dir.is_dir():
        return ""
    scan_root = (freeze_dir / "files") if (freeze_dir / "manifest.json").is_file() and (freeze_dir / "files").is_dir() else freeze_dir
    hasher, found = hashlib.sha256(), False
    for dirpath, dirnames, filenames in os.walk(scan_root, followlinks=False):
        dp = Path(dirpath)
        dirnames[:] = sorted(d for d in dirnames if not is_reparse_or_symlink(dp / d))
        for fname in sorted(filenames):
            full = dp / fname
            if is_reparse_or_symlink(full):
                continue
            try:
                data = full.read_bytes()
            except OSError:
                continue
            found = True
            hasher.update(full.relative_to(scan_root).as_posix().encode("utf-8") + b"\0" + hashlib.sha256(data).digest() + b"\n")
    return hasher.hexdigest()[:16] if found else ""


_PRESPAWN_BASELINE_MODES = frozenset({"red_to_green", "no_regression"})
_CACHE_ONLY_BASELINE_MODES = frozenset({"must_pass", "expect_red"})


def filter_prespawn_baseline_checks(
    checks: Sequence[AcceptanceCriterion],
) -> tuple[list[AcceptanceCriterion], list[AcceptanceCriterion]]:
    """Split checks into `(prespawn, cache_only)` using each criterion's effective check mode.

    `red_to_green` / `no_regression` need a real pre-spawn run so a preexisting failure is not blamed on
    the worker. `must_pass` / `expect_red` never consult the baseline verdict, so their cache entries can
    be read lazily without spawning any command. When `mode` is omitted (or names a known baseline mode)
    the verifier's `resolve_check_mode` decides from the id prefix, so implicit `spec*` checks are
    cache-only while other implicit ids stay prespawn. Unknown explicit modes stay conservatively
    prespawn. `verifier` imports this module, so the resolver is imported lazily to avoid a cycle.
    """

    prespawn: list[AcceptanceCriterion] = []
    cache_only: list[AcceptanceCriterion] = []
    known_modes = _PRESPAWN_BASELINE_MODES | _CACHE_ONLY_BASELINE_MODES
    for ac in checks:
        if ac.mode is None or ac.mode in known_modes:
            effective_mode = resolve_check_mode(ac.id, ac.mode)
        else:  # unknown/future explicit mode: conservatively require a real pre-spawn baseline
            effective_mode = ac.mode
        if effective_mode in _CACHE_ONLY_BASELINE_MODES:
            cache_only.append(ac)
        else:
            prespawn.append(ac)
    return prespawn, cache_only


def baseline_cache_key(
    ac: AcceptanceCriterion,
    contract: ProjectContract,
    *,
    project_root: Path | None = None,
    effective_env: Mapping[str, str] | None = None,
    frozen_digest: str = "",
) -> str:
    """Cache key binding the normalized command, check mode, env allowlist names plus a keyed digest of
    their effective values, platform/Python version, dependency lockfile contents, and frozen digest.

    The AC id is deliberately NOT part of the key: two criteria asking for the identical effective command
    share one baseline result and one single-flight lock (`cmd@<version>:<digest>`).
    """
    allowlist = sorted(contract.verification.env_allowlist)
    material = "\0".join(
        [
            (ac.check or "").strip(),
            str(ac.mode or ""),
            ",".join(allowlist),
            _effective_env_digest(allowlist, effective_env),
            sys.platform,
            f"{sys.version_info.major}.{sys.version_info.minor}",
            _lockfile_fingerprint(project_root),
            frozen_digest or "",
        ]
    )
    digest = hashlib.sha256(material.encode("utf-8")).hexdigest()[:16]
    return f"cmd@{BASELINE_CACHE_VERSION}:{digest}"


def tree_fingerprint(root: Path, extra_excludes: Iterable[str] | None = None) -> str:
    """Content fingerprint of a non-Git tree, pruning `extra_excludes` when provided."""
    patterns = _normalize_excludes(extra_excludes)
    if not patterns:
        return _snapshot_tree_fingerprint(root)
    hasher = hashlib.sha256()
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dp = Path(dirpath)
        rel_dir = "" if dp == root else dp.relative_to(root).as_posix()
        kept_dirs: list[str] = []
        for name in dirnames:
            rel = name if not rel_dir else f"{rel_dir}/{name}"
            if name in ENV_MANAGED_DIRS or name in ("__pycache__", ".pytest_cache"):
                continue
            if is_reparse_or_symlink(dp / name):
                continue
            if _is_excluded(name, rel, patterns, is_top=(dp == root)):
                continue
            kept_dirs.append(name)
        dirnames[:] = sorted(kept_dirs)
        for filename in sorted(filenames):
            full = dp / filename
            rel = filename if not rel_dir else f"{rel_dir}/{filename}"
            if is_reparse_or_symlink(full) or filename.endswith((".pyc", ".pyo")):
                continue
            if _is_excluded(filename, rel, patterns, is_top=(dp == root)):
                continue
            try:
                digest = hashlib.sha256(full.read_bytes()).hexdigest()
            except OSError:
                digest = "<unreadable>"
            hasher.update(rel.encode("utf-8"))
            hasher.update(b"\0" + digest.encode("ascii") + b"\n")
    return hasher.hexdigest()[:24]


def _positive_p4_change(records: list[dict[str, str]]) -> str | None:
    for record in records:
        raw = str(record.get("change") or "").strip()
        if raw.isdigit() and int(raw) > 0:
            return raw
    return None


def _p4_have_change_token(baseline_cwd: Path) -> tuple[str, bool] | None:
    """O(1) P4 identity: `(p4:<client>@<have>, pristine)` or `None` to fall back to a tree fingerprint."""
    try:
        info = detect_p4_workspace(baseline_cwd)
    except (OSError, RuntimeError, ValueError):
        return None
    if not info.is_p4:
        return None
    client = (info.client_name or "").strip()
    if not client:
        return None
    try:
        changes = _run_p4(
            baseline_cwd,
            ["-ztag", "changes", "-m", "1", f"//{client}/...#have"],
            timeout=3.0,
        )
        if changes.returncode != 0:
            return None
        change = _positive_p4_change(parse_ztag_records(changes.stdout or ""))
        if change is None:
            return None
        opened = _run_p4(baseline_cwd, ["-ztag", "opened"], timeout=3.0)
        if opened.returncode != 0:
            return None
        pristine = not parse_ztag_records(opened.stdout or "")
    except (FileNotFoundError, OSError, TimeoutError, ValueError, subprocess.TimeoutExpired):
        return None
    return f"p4:{client}@{change}", pristine


def baseline_identity(
    baseline_cwd: Path,
    base_commit: str | None,
    extra_excludes: Iterable[str] | None = None,
) -> tuple[str, bool]:
    """`(cache identity, pristine)`. A Git tree is pristine only if HEAD is `base_commit` and its content
    (staged + unstaged, ignoring EOL-only phantoms) is identical to it."""
    if not base_commit:
        p4_identity = _p4_have_change_token(baseline_cwd)
        if p4_identity is not None:
            return p4_identity
        return f"non-git:{tree_fingerprint(baseline_cwd, extra_excludes=extra_excludes)}", True
    head = _run_git(baseline_cwd, ["rev-parse", "HEAD"])
    if head.returncode != 0 or head.stdout.strip() != base_commit:
        return base_commit, False
    diff = _run_git(baseline_cwd, ["diff", "--quiet", "--ignore-cr-at-eol", base_commit, "--"])
    return base_commit, diff.returncode == 0


@contextmanager
def _baseline_lock(lock_file: Path, *, timeout_s: float = 600.0) -> Iterator[None]:
    """Cross-process single-flight mutex released automatically if the holder dies."""
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(str(lock_file), timeout=timeout_s, isolation_level=None)) as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield
        finally:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass


def ensure_baseline(
    *,
    ledger: Ledger,
    project_root: Path,
    base_commit: str | None,
    baseline_cwd: Path,
    checks: list[AcceptanceCriterion],
    contract: ProjectContract,
    extra_env: dict[str, str] | None = None,
    frozen_digest: str = "",
    cache_only_checks: Sequence[AcceptanceCriterion] = (),
) -> dict[str, dict[str, object]]:
    """Run (or fetch cached) baseline check results on `base_commit` so preexisting failures aren't blamed on workers.

    Checks without a trustworthy baseline (tree not pristine and nothing cached) are omitted from the result,
    which makes the verifier judge them strictly (no failure is treated as preexisting).

    `cache_only_checks` are resolved from the ledger only: they never spawn a command and (when all regular
    `checks` are absent and `base_commit` is provided) never spawn a `git` identity subprocess either.
    """
    runnable = [ac for ac in checks if ac.check and ac.check.strip()]
    cache_only = [ac for ac in cache_only_checks if ac.check and ac.check.strip()]
    if not runnable and not cache_only:
        return {}
    repo_hash = hashlib.sha256(str(project_root.resolve()).encode("utf-8")).hexdigest()[:12]
    db_path = getattr(ledger, "db_path", None)
    lock_dir = Path(db_path).parent / "workspace_locks" if db_path is not None else None
    effective_env = effective_allowlist_env(project_root, contract.verification.env_allowlist, extra_env=extra_env)

    # A Git baseline is keyed by the commit itself. The identity probe (HEAD + diff) is only needed to learn
    # whether the tree is pristine (i.e. whether a *missing* cache entry may be computed) or to fingerprint a
    # non-Git tree. Pure ledger lookups on an explicit commit must not pay for it.
    if runnable or not base_commit:
        commit_key, pristine = baseline_identity(
            baseline_cwd, base_commit, extra_excludes=contract.snapshot_exclude,
        )
    else:
        commit_key, pristine = str(base_commit), False

    results: dict[str, dict[str, object]] = {}
    lock_timeout = max(60.0, _resolve_timeout(None) + 30.0)

    def _cached(check_key: str) -> dict[str, object] | None:
        cached = ledger.get_baseline(repo_hash=repo_hash, base_commit=commit_key, check_id=check_key)
        if cached is None:
            return None
        return {
            "exit_code": int(cached["exit_code"]),
            "failed_cases": list(cached.get("failed_cases", [])),
            "excerpt": str(cached.get("excerpt", "")),
            "cache_hit": True,
        }

    for ac in runnable:
        check_key = baseline_cache_key(
            ac,
            contract,
            project_root=project_root,
            effective_env=effective_env,
            frozen_digest=frozen_digest,
        )
        cached_result = _cached(check_key)
        if cached_result is not None:
            results[ac.id] = cached_result
            continue
        if not pristine:
            continue

        digest = hashlib.sha256(f"{repo_hash}\0{commit_key}\0{check_key}".encode("utf-8")).hexdigest()[:16]
        lock_ctx = (
            _baseline_lock(lock_dir / f"baseline-{digest}.sqlite", timeout_s=lock_timeout)
            if lock_dir is not None
            else nullcontext()
        )
        with lock_ctx:
            cached_result = _cached(check_key)
            if cached_result is not None:
                results[ac.id] = cached_result
                continue

            # The baseline runs inside the worker's own worktree BEFORE dispatch: anything it leaves behind
            # would later be attributed to (and integrated as part of) the worker's candidate.
            state = capture_tree_state(baseline_cwd)
            try:
                assert ac.check is not None
                mode = resolve_check_mode(ac.id, ac.mode)
                pytest_check = is_pytest_command(ac.check)
                rc, out, failed = run_trusted_check_command(
                    ac.check,
                    cwd=baseline_cwd,
                    project_root=project_root,
                    env_allowlist=contract.verification.env_allowlist,
                    extra_env=extra_env,
                    pytest_passed_cases=set() if mode == "red_to_green" and pytest_check else None,
                    pytest_differential=mode == "no_regression" and pytest_check,
                )
            finally:
                restore_tree_state(state)

            results[ac.id] = {
                "exit_code": rc,
                "failed_cases": failed,
                "excerpt": out[-300:],
                "cache_hit": False,
            }
            if rc != TIMEOUT_EXIT_CODE and TIMEOUT_CASE not in failed and not is_launch_failure(rc, out):
                ledger.save_baseline(
                    repo_hash=repo_hash,
                    base_commit=commit_key,
                    check_id=check_key,
                    exit_code=rc,
                    failed_cases=failed,
                    excerpt=out[-300:],
                )

    for ac in cache_only:
        if ac.id in results:
            continue
        check_key = baseline_cache_key(
            ac,
            contract,
            project_root=project_root,
            effective_env=effective_env,
            frozen_digest=frozen_digest,
        )
        cached_result = _cached(check_key)
        if cached_result is not None:
            results[ac.id] = cached_result

    return results
