"""Wave 2 M5-a: replay import isolation guard (F14) subprocess specification tests."""

from __future__ import annotations

import os
import stat
import subprocess
import sys
import textwrap
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path

import pytest

from oh_bros.quality.replay_import_guard import (
    ReplayImportGuard,
    build_isolated_pythonpath,
    command_bypasses_import_guard,
    command_invokes_python,
    create_replay_import_guard,
)

_PRE_GUARD_DRIVER = textwrap.dedent(
    """
    import os
    import site
    import sys
    site.addsitedir(os.environ["OHBROS_FAKE_SITE"])
    import sitecustomize
    """
)


def _clean_python_env() -> dict[str, str]:
    env = dict(os.environ)
    for key in list(env):
        if key.upper().startswith("PYTHON"):
            env.pop(key, None)
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONUTF8"] = "1"
    return env


def _env(pythonpath: str, extra: Mapping[str, str] | None = None) -> dict[str, str]:
    env = _clean_python_env()
    env["PYTHONPATH"] = pythonpath
    if extra:
        env.update(extra)
    return env


def _run_python(
    code: str,
    *,
    cwd: Path,
    env: Mapping[str, str],
    args: Sequence[str] = (),
) -> subprocess.CompletedProcess[str]:
    argv = [sys.executable, *args, "-c", code]
    return subprocess.run(
        argv,
        cwd=str(cwd),
        env=dict(env),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
    )


def _fake_venv_site_dir(fake_venv: Path) -> Path:
    if os.name == "nt":
        return fake_venv / "Lib" / "site-packages"
    return fake_venv / "lib" / f"python{sys.version_info.major}.{sys.version_info.minor}" / "site-packages"


@contextmanager
def _guard(
    *,
    project_root: Path,
    exec_cwd: Path,
    venv_root: Path | None = None,
    base_dir: Path | None = None,
) -> Iterator[ReplayImportGuard]:
    guard = create_replay_import_guard(
        project_root=project_root,
        exec_cwd=exec_cwd,
        venv_root=venv_root,
        base_dir=base_dir,
    )
    try:
        yield guard
    finally:
        guard.cleanup()


def test_sys_path_project_root_entry_is_stripped_and_live_module_blocked(tmp_path: Path) -> None:
    project_root = tmp_path / "live_project"
    exec_cwd = tmp_path / "replay_tree"
    project_root.mkdir()
    exec_cwd.mkdir()
    (project_root / "only_in_live.py").write_text("SOURCE = 'live'\n", encoding="utf-8")
    (project_root / "in_both.py").write_text("SOURCE = 'live'\n", encoding="utf-8")
    (exec_cwd / "in_both.py").write_text("SOURCE = 'exec'\n", encoding="utf-8")

    child = textwrap.dedent(
        """
        import os
        import sys

        project_root = os.path.normcase(os.path.realpath(os.environ["OHBROS_TEST_PROJECT_ROOT"]))
        exec_cwd = os.path.normcase(os.path.realpath(os.environ["OHBROS_TEST_EXEC_CWD"]))
        resolved_path = [
            os.path.normcase(os.path.realpath(os.path.abspath(entry or os.getcwd())))
            for entry in sys.path
            if isinstance(entry, str)
        ]
        assert project_root not in resolved_path, resolved_path
        import in_both
        assert in_both.SOURCE == "exec", (in_both.SOURCE, in_both.__file__)
        origin = os.path.normcase(os.path.realpath(in_both.__file__))
        assert os.path.commonpath([origin, exec_cwd]) == exec_cwd, origin
        try:
            import only_in_live
        except ModuleNotFoundError:
            pass
        else:
            raise AssertionError("live module leaked: " + str(getattr(only_in_live, "__file__", "")))
        assert "only_in_live" not in sys.modules
        print("OK")
        """
    )
    with _guard(project_root=project_root, exec_cwd=exec_cwd) as guard:
        pythonpath = os.pathsep.join([str(guard.guard_dir), str(project_root), str(exec_cwd)])
        env = _env(
            pythonpath,
            {
                "OHBROS_TEST_PROJECT_ROOT": str(project_root),
                "OHBROS_TEST_EXEC_CWD": str(exec_cwd),
            },
        )
        result = _run_python(child, cwd=exec_cwd, env=env)
        assert result.returncode == 0, result.stderr
        assert "OK" in result.stdout
        assert guard.read_violation() is None


def test_pth_file_adding_project_root_is_stripped(tmp_path: Path) -> None:
    project_root = tmp_path / "live_project"
    exec_cwd = tmp_path / "replay_tree"
    project_root.mkdir()
    exec_cwd.mkdir()
    (project_root / "only_in_live.py").write_text("SOURCE = 'live'\n", encoding="utf-8")
    (project_root / "in_both.py").write_text("SOURCE = 'live'\n", encoding="utf-8")
    (exec_cwd / "in_both.py").write_text("SOURCE = 'exec'\n", encoding="utf-8")

    fake_venv = tmp_path / "fake_venv"
    sitedir = _fake_venv_site_dir(fake_venv)
    sitedir.mkdir(parents=True)
    (sitedir / "leak.pth").write_text(f"{project_root}\n", encoding="utf-8")

    body = textwrap.dedent(
        """
        import os
        import sys

        project_root = os.path.normcase(os.path.realpath(os.environ["OHBROS_TEST_PROJECT_ROOT"]))
        exec_cwd = os.path.normcase(os.path.realpath(os.environ["OHBROS_TEST_EXEC_CWD"]))
        resolved_path = [
            os.path.normcase(os.path.realpath(os.path.abspath(entry or os.getcwd())))
            for entry in sys.path
            if isinstance(entry, str)
        ]
        assert project_root not in resolved_path, resolved_path
        import in_both
        assert in_both.SOURCE == "exec", (in_both.SOURCE, in_both.__file__)
        origin = os.path.normcase(os.path.realpath(in_both.__file__))
        assert os.path.commonpath([origin, exec_cwd]) == exec_cwd, origin
        try:
            import only_in_live
        except ModuleNotFoundError:
            pass
        else:
            raise AssertionError("pth live module leaked: " + str(getattr(only_in_live, "__file__", "")))
        print("OK")
        """
    )
    with _guard(project_root=project_root, exec_cwd=exec_cwd) as guard:
        env = _env(
            build_isolated_pythonpath(guard_dir=guard.guard_dir, exec_cwd=exec_cwd),
            {
                "VIRTUAL_ENV": str(fake_venv),
                "OHBROS_FAKE_SITE": str(sitedir),
                "OHBROS_TEST_PROJECT_ROOT": str(project_root),
                "OHBROS_TEST_EXEC_CWD": str(exec_cwd),
            },
        )
        result = _run_python(_PRE_GUARD_DRIVER + body, cwd=exec_cwd, env=env, args=("-S",))
        assert result.returncode == 0, result.stderr
        assert "OK" in result.stdout
        assert guard.read_violation() is None


def test_editable_meta_path_finder_rejects_live_origin_then_falls_back_to_exec_cwd(tmp_path: Path) -> None:
    project_root = tmp_path / "live_project"
    exec_cwd = tmp_path / "replay_tree"
    project_root.mkdir()
    exec_cwd.mkdir()
    (project_root / "live_pkg.py").write_text("SOURCE = 'live'\n", encoding="utf-8")

    fake_venv = tmp_path / "fake_venv"
    sitedir = _fake_venv_site_dir(fake_venv)
    sitedir.mkdir(parents=True)
    (sitedir / "fake_editable_finder.py").write_text(
        textwrap.dedent(
            """
            import importlib.util
            import os
            import sys

            ROOT = os.path.realpath(os.environ["OHBROS_FAKE_EDITABLE_ROOT"])
            OBSERVED = []


            class _Finder:
                def find_spec(self, fullname, path=None, target=None):
                    OBSERVED.append(fullname)
                    if fullname != "live_pkg":
                        return None
                    candidate = os.path.join(ROOT, "live_pkg.py")
                    if not os.path.isfile(candidate):
                        return None
                    return importlib.util.spec_from_file_location("live_pkg", candidate)


            def install():
                sys.meta_path.insert(0, _Finder())
            """
        ),
        encoding="utf-8",
    )
    (sitedir / "00_editable.pth").write_text(
        "import fake_editable_finder; fake_editable_finder.install()\n", encoding="utf-8"
    )

    common_body = textwrap.dedent(
        """
        import os
        import sys

        project_root = os.path.normcase(os.path.realpath(os.environ["OHBROS_TEST_PROJECT_ROOT"]))
        exec_cwd = os.path.normcase(os.path.realpath(os.environ["OHBROS_TEST_EXEC_CWD"]))
        resolved_path = [
            os.path.normcase(os.path.realpath(os.path.abspath(entry or os.getcwd())))
            for entry in sys.path
            if isinstance(entry, str)
        ]
        assert project_root not in resolved_path, resolved_path
        import fake_editable_finder
        """
    )
    blocked_body = common_body + textwrap.dedent(
        """
        try:
            import live_pkg
        except ModuleNotFoundError:
            pass
        else:
            raise AssertionError("editable finder leaked live project module: " + str(live_pkg.__file__))
        assert "live_pkg" in fake_editable_finder.OBSERVED, fake_editable_finder.OBSERVED
        print("BLOCKED")
        """
    )
    fallback_body = common_body + textwrap.dedent(
        """
        import live_pkg
        assert live_pkg.SOURCE == "exec", (live_pkg.SOURCE, live_pkg.__file__)
        origin = os.path.normcase(os.path.realpath(live_pkg.__file__))
        assert os.path.commonpath([origin, exec_cwd]) == exec_cwd, origin
        assert "live_pkg" in fake_editable_finder.OBSERVED, fake_editable_finder.OBSERVED
        print("FALLBACK")
        """
    )
    with _guard(project_root=project_root, exec_cwd=exec_cwd) as guard:
        extra = {
            "VIRTUAL_ENV": str(fake_venv),
            "OHBROS_FAKE_SITE": str(sitedir),
            "OHBROS_FAKE_EDITABLE_ROOT": str(project_root),
            "OHBROS_TEST_PROJECT_ROOT": str(project_root),
            "OHBROS_TEST_EXEC_CWD": str(exec_cwd),
        }
        env = _env(
            build_isolated_pythonpath(guard_dir=guard.guard_dir, exec_cwd=exec_cwd),
            extra,
        )
        blocked = _run_python(_PRE_GUARD_DRIVER + blocked_body, cwd=exec_cwd, env=env, args=("-S",))
        assert blocked.returncode == 0, blocked.stderr
        assert "BLOCKED" in blocked.stdout
        assert guard.read_violation() is None

        (exec_cwd / "live_pkg.py").write_text("SOURCE = 'exec'\n", encoding="utf-8")
        fallback = _run_python(_PRE_GUARD_DRIVER + fallback_body, cwd=exec_cwd, env=env, args=("-S",))
        assert fallback.returncode == 0, fallback.stderr
        assert "FALLBACK" in fallback.stdout
        assert guard.read_violation() is None


def test_legacy_find_module_finder_is_guarded(tmp_path: Path) -> None:
    project_root = tmp_path / "live_project"
    exec_cwd = tmp_path / "replay_tree"
    project_root.mkdir()
    exec_cwd.mkdir()
    (project_root / "legacy_mod.py").write_text("SOURCE = 'live'\n", encoding="utf-8")

    fake_venv = tmp_path / "fake_venv"
    sitedir = _fake_venv_site_dir(fake_venv)
    sitedir.mkdir(parents=True)
    (sitedir / "fake_legacy_finder.py").write_text(
        textwrap.dedent(
            """
            import importlib.machinery
            import importlib.util
            import os
            import sys

            ROOT = os.path.realpath(os.environ["OHBROS_FAKE_LEGACY_ROOT"])


            class _LegacyLoader:
                def get_filename(self, fullname):
                    return os.path.join(ROOT, "legacy_mod.py")

                def get_code(self, fullname):
                    return compile("SOURCE = 'live'\\n", self.get_filename(fullname), "exec")

                def get_source(self, fullname):
                    return "SOURCE = 'live'\\n"

                def is_package(self, fullname):
                    return False


            class _LegacyFinder:
                def find_module(self, fullname, path=None):
                    if fullname != "legacy_mod":
                        return None
                    if not os.path.isfile(os.path.join(ROOT, "legacy_mod.py")):
                        return None
                    return _LegacyLoader()


            def install():
                sys.meta_path.insert(0, _LegacyFinder())
            """
        ),
        encoding="utf-8",
    )
    (sitedir / "00_legacy.pth").write_text(
        "import fake_legacy_finder; fake_legacy_finder.install()\n", encoding="utf-8"
    )
    body = textwrap.dedent(
        """
        import fake_legacy_finder
        try:
            import legacy_mod
        except ModuleNotFoundError:
            pass
        else:
            raise AssertionError("legacy finder leaked live module: " + str(legacy_mod.__file__))
        print("LEGACY_BLOCKED")
        """
    )
    with _guard(project_root=project_root, exec_cwd=exec_cwd) as guard:
        env = _env(
            build_isolated_pythonpath(guard_dir=guard.guard_dir, exec_cwd=exec_cwd),
            {
                "VIRTUAL_ENV": str(fake_venv),
                "OHBROS_FAKE_SITE": str(sitedir),
                "OHBROS_FAKE_LEGACY_ROOT": str(project_root),
            },
        )
        result = _run_python(_PRE_GUARD_DRIVER + body, cwd=exec_cwd, env=env, args=("-S",))
        assert result.returncode == 0, result.stderr
        assert "LEGACY_BLOCKED" in result.stdout
        assert guard.read_violation() is None


def test_namespace_package_split_between_project_root_and_exec_cwd(tmp_path: Path) -> None:
    project_root = tmp_path / "live_project"
    exec_cwd = tmp_path / "replay_tree"
    (project_root / "ns").mkdir(parents=True)
    (exec_cwd / "ns").mkdir(parents=True)
    (project_root / "ns" / "live_mod.py").write_text("SOURCE = 'live'\n", encoding="utf-8")
    (exec_cwd / "ns" / "iso_mod.py").write_text("SOURCE = 'exec'\n", encoding="utf-8")

    child = textwrap.dedent(
        """
        import os
        import ns.iso_mod

        project_root = os.path.normcase(os.path.realpath(os.environ["OHBROS_TEST_PROJECT_ROOT"]))
        exec_cwd = os.path.normcase(os.path.realpath(os.environ["OHBROS_TEST_EXEC_CWD"]))
        origin = os.path.normcase(os.path.realpath(ns.iso_mod.__file__))
        assert os.path.commonpath([origin, exec_cwd]) == exec_cwd, origin
        for location in list(ns.__path__):
            normalized = os.path.normcase(os.path.realpath(location))
            assert os.path.commonpath([normalized, project_root]) != project_root, location
        try:
            import ns.live_mod
        except ModuleNotFoundError:
            pass
        else:
            raise AssertionError("namespace live module leaked: " + str(ns.live_mod.__file__))
        print("OK")
        """
    )
    with _guard(project_root=project_root, exec_cwd=exec_cwd) as guard:
        pythonpath = os.pathsep.join([str(guard.guard_dir), str(project_root), str(exec_cwd)])
        env = _env(
            pythonpath,
            {
                "OHBROS_TEST_PROJECT_ROOT": str(project_root),
                "OHBROS_TEST_EXEC_CWD": str(exec_cwd),
            },
        )
        result = _run_python(child, cwd=exec_cwd, env=env)
        assert result.returncode == 0, result.stderr
        assert "OK" in result.stdout
        assert guard.read_violation() is None


def test_namespace_spec_locations_mixing_live_and_exec_are_filtered(tmp_path: Path) -> None:
    project_root = tmp_path / "live_project"
    exec_cwd = tmp_path / "replay_tree"
    (project_root / "mixedns").mkdir(parents=True)
    (exec_cwd / "mixedns").mkdir(parents=True)
    (project_root / "mixedns" / "live_mod.py").write_text("SOURCE = 'live'\n", encoding="utf-8")
    (exec_cwd / "mixedns" / "iso_mod.py").write_text("SOURCE = 'exec'\n", encoding="utf-8")

    fake_venv = tmp_path / "fake_venv"
    sitedir = _fake_venv_site_dir(fake_venv)
    sitedir.mkdir(parents=True)
    (sitedir / "fake_ns_finder.py").write_text(
        textwrap.dedent(
            """
            import importlib.machinery
            import os
            import sys


            class _NamespaceFinder:
                def find_spec(self, fullname, path=None, target=None):
                    if fullname != "mixedns":
                        return None
                    live_root = os.environ["OHBROS_MIXED_LIVE"]
                    exec_root = os.environ["OHBROS_MIXED_EXEC"]
                    spec = importlib.machinery.ModuleSpec("mixedns", None, is_package=True)
                    spec.submodule_search_locations = [
                        os.path.join(live_root, "mixedns"),
                        os.path.join(exec_root, "mixedns"),
                    ]
                    return spec


            def install():
                sys.meta_path.insert(0, _NamespaceFinder())
            """
        ),
        encoding="utf-8",
    )
    (sitedir / "00_namespace.pth").write_text(
        "import fake_ns_finder; fake_ns_finder.install()\n", encoding="utf-8"
    )
    body = textwrap.dedent(
        """
        import os
        import mixedns.iso_mod

        project_root = os.path.normcase(os.path.realpath(os.environ["OHBROS_TEST_PROJECT_ROOT"]))
        exec_cwd = os.path.normcase(os.path.realpath(os.environ["OHBROS_TEST_EXEC_CWD"]))
        origin = os.path.normcase(os.path.realpath(mixedns.iso_mod.__file__))
        assert os.path.commonpath([origin, exec_cwd]) == exec_cwd, origin
        locations = [os.path.normcase(os.path.realpath(loc)) for loc in list(mixedns.__path__)]
        assert all(os.path.commonpath([loc, project_root]) != project_root for loc in locations), locations
        try:
            import mixedns.live_mod
        except ModuleNotFoundError:
            pass
        else:
            raise AssertionError("mixed namespace live module leaked: " + str(mixedns.live_mod.__file__))
        print("OK")
        """
    )
    with _guard(project_root=project_root, exec_cwd=exec_cwd) as guard:
        env = _env(
            build_isolated_pythonpath(guard_dir=guard.guard_dir, exec_cwd=exec_cwd),
            {
                "VIRTUAL_ENV": str(fake_venv),
                "OHBROS_FAKE_SITE": str(sitedir),
                "OHBROS_MIXED_LIVE": str(project_root),
                "OHBROS_MIXED_EXEC": str(exec_cwd),
                "OHBROS_TEST_PROJECT_ROOT": str(project_root),
                "OHBROS_TEST_EXEC_CWD": str(exec_cwd),
            },
        )
        result = _run_python(_PRE_GUARD_DRIVER + body, cwd=exec_cwd, env=env, args=("-S",))
        assert result.returncode == 0, result.stderr
        assert "OK" in result.stdout
        assert guard.read_violation() is None


def test_preloaded_live_module_fails_guard_and_writes_marker(tmp_path: Path) -> None:
    project_root = tmp_path / "live_project"
    exec_cwd = tmp_path / "replay_tree"
    project_root.mkdir()
    exec_cwd.mkdir()
    (project_root / "preloaded_live.py").write_text("SOURCE = 'live'\n", encoding="utf-8")

    fake_venv = tmp_path / "fake_venv"
    sitedir = _fake_venv_site_dir(fake_venv)
    sitedir.mkdir(parents=True)
    (sitedir / "00_path.pth").write_text(f"{project_root}\n", encoding="utf-8")
    (sitedir / "01_preload.pth").write_text("import preloaded_live\n", encoding="utf-8")

    body = textwrap.dedent(
        """
        print("UNREACHABLE")
        """
    )
    with _guard(project_root=project_root, exec_cwd=exec_cwd) as guard:
        env = _env(
            build_isolated_pythonpath(guard_dir=guard.guard_dir, exec_cwd=exec_cwd),
            {
                "VIRTUAL_ENV": str(fake_venv),
                "OHBROS_FAKE_SITE": str(sitedir),
            },
        )
        result = _run_python(_PRE_GUARD_DRIVER + body, cwd=exec_cwd, env=env, args=("-S",))
        assert result.returncode == 97, (result.returncode, result.stdout, result.stderr)
        assert "UNREACHABLE" not in result.stdout
        violation = guard.read_violation()
        assert violation is not None
        assert "preloaded" in violation
        assert "preloaded_live" in violation
        assert len(violation) <= 300
        assert "oh-bros replay import guard" in result.stderr


def test_stdlib_and_venv_site_packages_remain_importable(tmp_path: Path) -> None:
    project_root = tmp_path / "live_project"
    exec_cwd = tmp_path / "replay_tree"
    project_root.mkdir()
    exec_cwd.mkdir()
    venv_root = project_root / ".venv"
    venv_site = venv_root / "Lib" / "site-packages"
    venv_site.mkdir(parents=True)
    (venv_site / "venv_only.py").write_text("SOURCE = 'venv'\n", encoding="utf-8")
    (project_root / "live_only.py").write_text("SOURCE = 'live'\n", encoding="utf-8")

    child = textwrap.dedent(
        """
        import json
        import os
        import pathlib
        import sys
        import venv_only

        project_root = os.path.normcase(os.path.realpath(os.environ["OHBROS_TEST_PROJECT_ROOT"]))
        venv_root = os.path.normcase(os.path.realpath(os.environ["OHBROS_TEST_VENV_ROOT"]))
        venv_site = os.path.normcase(os.path.realpath(os.environ["OHBROS_TEST_VENV_SITE"]))
        assert json.dumps({"a": 1}) == '{"a": 1}'
        assert pathlib.Path(os.getcwd()).is_dir()
        origin = os.path.normcase(os.path.realpath(venv_only.__file__))
        assert os.path.commonpath([origin, venv_root]) == venv_root, origin
        resolved_path = [
            os.path.normcase(os.path.realpath(os.path.abspath(entry or os.getcwd())))
            for entry in sys.path
            if isinstance(entry, str)
        ]
        assert venv_site in resolved_path, resolved_path
        assert project_root not in resolved_path, resolved_path
        try:
            import live_only
        except ModuleNotFoundError:
            pass
        else:
            raise AssertionError("live module leaked despite venv carve-out: " + str(live_only.__file__))
        print("OK")
        """
    )
    with _guard(project_root=project_root, exec_cwd=exec_cwd, venv_root=venv_root) as guard:
        pythonpath = os.pathsep.join(
            [str(guard.guard_dir), str(venv_site), str(project_root), str(exec_cwd)]
        )
        env = _env(
            pythonpath,
            {
                "OHBROS_TEST_PROJECT_ROOT": str(project_root),
                "OHBROS_TEST_VENV_ROOT": str(venv_root),
                "OHBROS_TEST_VENV_SITE": str(venv_site),
            },
        )
        result = _run_python(child, cwd=exec_cwd, env=env)
        assert result.returncode == 0, result.stderr
        assert "OK" in result.stdout
        assert guard.read_violation() is None


def test_chained_sitecustomize_loads_from_exec_cwd_but_not_live_project_root(tmp_path: Path) -> None:
    project_root = tmp_path / "live_project"
    exec_cwd = tmp_path / "replay_tree"
    project_root.mkdir()
    exec_cwd.mkdir()
    (project_root / "sitecustomize.py").write_text("LEAKED_FROM_LIVE = True\n", encoding="utf-8")
    (exec_cwd / "sitecustomize.py").write_text("CHAINED_FROM_EXEC = True\n", encoding="utf-8")

    child = textwrap.dedent(
        """
        import os
        import sitecustomize

        exec_cwd = os.path.normcase(os.path.realpath(os.environ["OHBROS_TEST_EXEC_CWD"]))
        origin = os.path.normcase(os.path.realpath(sitecustomize.__file__))
        assert os.path.commonpath([origin, exec_cwd]) == exec_cwd, origin
        assert getattr(sitecustomize, "CHAINED_FROM_EXEC", False) is True
        assert not hasattr(sitecustomize, "LEAKED_FROM_LIVE")
        print("OK")
        """
    )
    with _guard(project_root=project_root, exec_cwd=exec_cwd) as guard:
        pythonpath = os.pathsep.join([str(guard.guard_dir), str(project_root), str(exec_cwd)])
        env = _env(pythonpath, {"OHBROS_TEST_EXEC_CWD": str(exec_cwd)})
        result = _run_python(child, cwd=exec_cwd, env=env)
        assert result.returncode == 0, result.stderr
        assert "OK" in result.stdout
        assert guard.read_violation() is None


def test_build_isolated_pythonpath_orders_guard_src_and_exec_cwd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project_root = tmp_path / "live"
    exec_cwd = tmp_path / "replay"
    guard_dir = tmp_path / "guard"
    project_root.mkdir()
    exec_cwd.mkdir()
    guard_dir.mkdir()
    monkeypatch.setenv("PYTHONPATH", str(project_root))

    without_src = build_isolated_pythonpath(guard_dir=guard_dir, exec_cwd=exec_cwd)
    assert without_src.split(os.pathsep) == [str(guard_dir), str(exec_cwd)]
    assert str(project_root) not in without_src.split(os.pathsep)

    (exec_cwd / "src").mkdir()
    with_src = build_isolated_pythonpath(guard_dir=guard_dir, exec_cwd=exec_cwd)
    assert with_src.split(os.pathsep) == [str(guard_dir), str(exec_cwd / "src"), str(exec_cwd)]
    assert str(project_root) not in with_src.split(os.pathsep)


@pytest.mark.parametrize(
    "cmd",
    [
        "python -I",
        "python3 -E",
        "python.exe -B -S",
        "python -uIE",
        "uv run --frozen python -S -m pytest",
        "echo ok && python -I foo.py",
        "poetry run python -E script.py",
        "env FOO=1 python -S script.py",
        "echo ok; python3 -I",
        "echo ok & python -I",
        "python -W ignore -I script.py",
        "python -X dev -E -m pytest",
        '"C:\\Python312\\python.exe" -I script.py',
        "py -3.11 -I script.py",
        "bash -c 'python -I script.py'",
        "python -Ic pass",
        "uv --managed-python run python -I",
        "uv run --managed-python python -I",
        "uv run --python-downloads never python -I",
        "uv run --cache-dir /tmp python -I",
        "(python -I -m pytest) 2>&1",
        "{ python -I -m pytest; } > out.log",
        'env -S "python -I -m pytest"',
        'env --split-string "python -I -m pytest"',
        'env --split-string="python -I -m pytest"',
        'FOO=1 sh -c "python -I -m pytest"',
        'env FOO=1 sh -c "python -I -m pytest"',
    ],
)
def test_command_bypasses_import_guard_flags_explicit_python_flags(cmd: str) -> None:
    reason = command_bypasses_import_guard(cmd)
    assert reason is not None, cmd
    assert "bypasses" in reason


@pytest.mark.parametrize(
    "cmd",
    [
        "",
        "python -c \"print('-I')\"",
        "python -m pytest -q",
        "uv run --frozen --extra dev python -m pytest",
        "python -B -m unittest",
        "python -c \"raise SystemExit(0)\"",
        "python -B -u script.py",
        "python -m pytest -I",
        "python script.py -I",
        "python -- -I",
        "pytest -I",
        "echo python -I",
        "python -W ignore -m pytest",
        "py -3.11 script.py -I",
        "poetry run python -m pytest -q",
        "env -u OTHER python -m pytest",
        "uv --offline run python -m pytest",
        "uv --directory x run pytest -q",
        "(python -m pytest)",
        "{ python -m unittest; }",
        "uv run --frozen --offline --isolated --no-project --no-sync --locked python -m pytest",
        "(python -m pytest) 2>&1",
        "{ python -m unittest; } > out.log",
        "uv --managed-python run python -m pytest",
        'env -S "python -m pytest"',
    ],
)
def test_command_bypasses_import_guard_allows_guarded_invocations(cmd: str) -> None:
    assert command_bypasses_import_guard(cmd) is None, cmd


@pytest.mark.parametrize(
    "cmd",
    [
        "(python -I -m pytest)",
        "{ python -S -c 1; }",
        "uv --offline run python -I -m pytest",
        "uv --directory x run python -E",
        "uv -q --frozen run python -S",
        "poetry -C foo run python -I",
        "echo $(python -I -m pytest)",
    ],
)
def test_command_bypasses_import_guard_subshells_and_runner_globals(cmd: str) -> None:
    reason = command_bypasses_import_guard(cmd)
    assert reason is not None, cmd
    assert "bypasses" in reason


@pytest.mark.parametrize(
    "cmd",
    [
        "env -u PYTHONPATH python -m unittest",
        "env -uPYTHONPATH python -m unittest",
        "env --unset PYTHONPATH python",
        "env --unset=PYTHONPATH python",
        "env -i python",
        "env --ignore-environment python",
        "PYTHONPATH= python",
        "PYTHONPATH=/tmp python -m pytest",
        "unset PYTHONPATH",
        "export PYTHONPATH=",
        "Remove-Item Env:PYTHONPATH",
        "$env:PYTHONPATH=",
        "$env:PYTHONPATH = ''",
        "$env:PYTHONPATH =\"\"",
        'env -S "-u PYTHONPATH python -m pytest"',
        "del env:PYTHONPATH",
        "set PYTHONPATH=",
    ],
)
def test_command_bypasses_import_guard_pythonpath_overrides(cmd: str) -> None:
    assert command_bypasses_import_guard(cmd) == (
        "command clears or overrides PYTHONPATH, bypassing the replay import guard"
    )


@pytest.mark.parametrize(
    ("cmd", "expected"),
    [
        ("pytest -q", True),
        ("py.test tests", True),
        ("python -m pytest", True),
        ("python3 -m unittest", True),
        ("py -3.11 script.py", True),
        ("mypy src", True),
        ("unittest discover", True),
        ("tox", True),
        ("nox", True),
        ("flake8 src", True),
        ("coverage run -m pytest", True),
        ("uv --offline run python -m pytest", True),
        ("uv --directory x run pytest -q", True),
        ("(pytest -q)", True),
        ("{ python -m unittest; }", True),
        ('sh -c "pytest -q"', True),
        ("uv run -m mymod", True),
        ("uv run --module mymod", True),
        ("uv run --module=mymod", True),
        ("(python -m pytest) 2>&1", True),
        ("{ python -m unittest; } > out.log", True),
        ('FOO=1 sh -c "python -m pytest"', True),
        ('env FOO=1 sh -c "python -m pytest"', True),
        ('env -S "python -m pytest"', True),
        ('env --split-string="python -m mymod"', True),
        ("ruff check", False),
        ("npm test", False),
        ("node script.js", False),
        ("cargo test", False),
        ("git status", False),
        ("echo hi", False),
        ("true", False),
        ("sh", False),
        ('sh -c "echo hi"', False),
        ("", False),
    ],
)
def test_command_invokes_python(cmd: str, expected: bool) -> None:
    assert command_invokes_python(cmd) is expected


def test_was_loaded_is_false_until_sitecustomize_runs(tmp_path: Path) -> None:
    project_root = tmp_path / "live"
    exec_cwd = tmp_path / "replay"
    project_root.mkdir()
    exec_cwd.mkdir()
    guard = create_replay_import_guard(project_root=project_root, exec_cwd=exec_cwd, base_dir=tmp_path)
    try:
        assert guard.loaded_marker == guard.guard_dir / ".import_guard_loaded"
        assert guard.was_loaded() is False
        result = _run_python("import sys", cwd=exec_cwd, env=_env(str(guard.guard_dir)))
        assert result.returncode == 0, result.stderr
        assert guard.was_loaded() is True
        assert guard.loaded_marker.read_text(encoding="utf-8") == "ok"
    finally:
        guard.cleanup()
    assert guard.was_loaded() is False


def test_cleanup_removes_guard_dir_readonly_files_and_is_idempotent(tmp_path: Path) -> None:
    project_root = tmp_path / "live"
    exec_cwd = tmp_path / "replay"
    project_root.mkdir()
    exec_cwd.mkdir()
    guard = create_replay_import_guard(project_root=project_root, exec_cwd=exec_cwd, base_dir=tmp_path)
    guard_dir = guard.guard_dir
    try:
        assert guard_dir.is_dir()
        assert (guard_dir / "sitecustomize.py").is_file()
        assert guard_dir.name.startswith("ohbros-replay-guard-")
        readonly_file = guard_dir / "readonly.txt"
        readonly_file.write_text("x", encoding="utf-8")
        readonly_dir = guard_dir / "nested"
        readonly_dir.mkdir()
        readonly_nested = readonly_dir / "inside.txt"
        readonly_nested.write_text("y", encoding="utf-8")
        guard.failure_marker.write_text("violation text", encoding="utf-8")
        for target in (readonly_file, readonly_nested, guard.failure_marker):
            os.chmod(target, stat.S_IREAD)
        os.chmod(readonly_dir, stat.S_IREAD)
        guard.cleanup()
        assert not guard_dir.exists()
        assert guard.read_violation() is None
        guard.cleanup()
        assert not guard_dir.exists()
    finally:
        guard.cleanup()

    sibling_dir = tmp_path / "sibling-guard"
    sibling_dir.mkdir()
    sibling_marker = tmp_path / "sibling-marker.txt"
    sibling_marker.write_text("sibling violation", encoding="utf-8")
    sibling = ReplayImportGuard(guard_dir=sibling_dir, failure_marker=sibling_marker)
    sibling.cleanup()
    assert not sibling_dir.exists()
    assert not sibling_marker.exists()
    sibling.cleanup()


def test_read_violation_strips_and_bounds_marker_text(tmp_path: Path) -> None:
    project_root = tmp_path / "live"
    exec_cwd = tmp_path / "replay"
    project_root.mkdir()
    exec_cwd.mkdir()
    guard = create_replay_import_guard(project_root=project_root, exec_cwd=exec_cwd, base_dir=tmp_path)
    try:
        assert guard.read_violation() is None
        guard.failure_marker.write_text("  " + "x" * 500 + "\n", encoding="utf-8")
        violation = guard.read_violation()
        assert violation == "x" * 300
    finally:
        guard.cleanup()


def test_create_guard_avoids_project_and_exec_dirs_and_embeds_repr(tmp_path: Path) -> None:
    project_root = tmp_path / "live project's root"
    exec_cwd = tmp_path / "replay"
    project_root.mkdir()
    exec_cwd.mkdir()
    with _guard(project_root=project_root, exec_cwd=exec_cwd, base_dir=project_root) as guard:
        normalized_guard = Path(os.path.normcase(os.path.realpath(guard.guard_dir)))
        normalized_root = Path(os.path.normcase(os.path.realpath(project_root)))
        normalized_exec = Path(os.path.normcase(os.path.realpath(exec_cwd)))
        assert not normalized_guard.is_relative_to(normalized_root)
        assert not normalized_guard.is_relative_to(normalized_exec)
        assert guard.guard_dir.name.startswith("ohbros-replay-guard-")
        assert guard.failure_marker == guard.guard_dir / ".import_guard_violation"
        source = (guard.guard_dir / "sitecustomize.py").read_text(encoding="utf-8")
        compile(source, str(guard.guard_dir / "sitecustomize.py"), "exec")
        assert repr(os.path.realpath(project_root)) in source
        assert repr(os.path.realpath(guard.guard_dir)) in source
        assert repr(str(guard.failure_marker)) in source

    base = tmp_path / "guard-base"
    base.mkdir()
    with _guard(project_root=project_root, exec_cwd=exec_cwd, base_dir=base) as placed:
        assert Path(os.path.realpath(placed.guard_dir)).parent == Path(os.path.realpath(base))
