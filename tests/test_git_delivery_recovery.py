"""Git delivery must reconcile the recorded branch, index and files after a process dies."""

import os
import subprocess
import sys
from textwrap import dedent

import pytest

from oh_bros.workspace import integrator
from test_m4_apply_mark_applied_spec import RUN, _git, _init_env, _make_integration
from test_v08_f03_f04_f13_release_and_review_spec import _verify_and_review


@pytest.fixture
def delivery(tmp_path, monkeypatch):
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"):
        monkeypatch.delenv(key, raising=False)
    env = _init_env(tmp_path, monkeypatch)
    tip = _make_integration(env)
    _verify_and_review(env, RUN, tip)
    return env, tip


def _apply(env):
    return integrator.apply_run_to_main(RUN, mode="apply", ledger=env.ledger, paths=env.paths)


def _rollback(env):
    return integrator.rollback_run(RUN, ledger=env.ledger, paths=env.paths)


def _values(repo):
    return _git(repo, "show", ":src/app.py"), (repo / "src/app.py").read_text().strip()


def test_apply_pins_branch_before_gate(delivery, monkeypatch):
    env, _ = delivery
    original_gate = integrator._evaluate_release_gate
    original = integrator._branch_ref(env.repo)

    def switch(*args, **kwargs):
        gate = original_gate(*args, **kwargs)
        _git(env.repo, "checkout", "-b", "other-at-base")
        return gate

    monkeypatch.setattr(integrator, "_evaluate_release_gate", switch)
    assert _apply(env)["error"] == "base_moved"
    assert _git(env.repo, "symbolic-ref", "--short", "HEAD") == "other-at-base"
    assert _git(env.repo, "rev-parse", "HEAD") == _git(env.repo, "rev-parse", original) == env.base
    assert _values(env.repo) == ("VALUE = 1", "VALUE = 1")
    assert env.ledger.get_run(RUN)["applied_state"] == "unapplied"


def test_apply_and_rollback_file_to_directory(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    (env.repo / "entry").write_text("before")
    _git(env.repo, "add", "entry")
    _git(env.repo, "commit", "-m", "file")
    base = _git(env.repo, "rev-parse", "HEAD")
    (env.repo / "entry").unlink()
    (env.repo / "entry").mkdir()
    (env.repo / "entry/item").write_text("after")
    (env.repo / "entry/nested").mkdir()
    (env.repo / "entry/nested/child").write_text("nested")
    _git(env.repo, "add", "entry")
    _git(env.repo, "commit", "-m", "directory")
    tip = _git(env.repo, "rev-parse", "HEAD")
    branch = integrator._branch_ref(env.repo)
    def move(old, new):
        return integrator._move_git_tree(env.repo, branch, old, old, new, on_prepared=lambda: None, recovering=False)

    for old, new in [(tip, base), (base, tip)]:
        assert move(old, new) is None
        assert _git(env.repo, "rev-parse", "HEAD") == new
        assert not _git(env.repo, "status", "--porcelain")

    # Collapsing the directory must not discard a local file, including one ignored by Git.
    local = env.repo / "entry/local"
    local.write_text("operator data")
    for ignored in (False, True):
        if ignored:
            (env.repo / ".git/info/exclude").write_text("/entry/local\n")
        with pytest.raises((RuntimeError, ValueError)):
            move(tip, base)
        assert local.read_text() == "operator data" and _git(env.repo, "rev-parse", "HEAD") == tip
    _git(env.repo, "add", "-f", "entry/local")
    with pytest.raises((RuntimeError, ValueError)):
        move(tip, base)
    assert _git(env.repo, "show", ":entry/local") == local.read_text() == "operator data"
    assert _git(env.repo, "rev-parse", "HEAD") == tip


@pytest.mark.parametrize("event", ["commit", "switch-branch"])
def test_rollback_rejects_external_change_after_reading_head(delivery, monkeypatch, event):
    env, tip = delivery
    assert _apply(env)["ok"]
    original = _git(env.repo, "symbolic-ref", "HEAD")
    branch = integrator._branch_ref
    external = []

    def change_after_read(project):
        ref = branch(project)
        if project == env.repo and not external:
            if event == "commit":
                (project / "other.txt").write_text("independent work")
                _git(project, "add", "other.txt")
                _git(project, "commit", "-m", "operator change")
            else:
                _git(project, "checkout", "-b", "other-at-same-commit")
            external.append((branch(project), _git(project, "rev-parse", "HEAD")))
        return ref

    monkeypatch.setattr(integrator, "_branch_ref", change_after_read)
    result = _rollback(env)
    assert external and not result["ok"], result
    assert (branch(env.repo), _git(env.repo, "rev-parse", "HEAD")) == external[0]
    assert _git(env.repo, "rev-parse", original) == (tip if event == "switch-branch" else external[0][1])
    if event == "commit":
        assert (env.repo / "other.txt").read_text() == "independent work"
    assert _values(env.repo) == ("VALUE = 2", "VALUE = 2")
    assert env.ledger.get_run(RUN)["applied_state"] == "applied"


def test_git_transaction_holds_head_during_write_and_checks_files_before_success(delivery, monkeypatch):
    env, tip = delivery
    git = integrator._git
    transitions = []

    def after_write(project, *args, **kwargs):
        result = git(project, *args, **kwargs)
        if args[:3] == ("read-tree", "-u", "-m"):
            source, target = args[-2:]
            transitions.append((source, target))
            other = subprocess.run(["git", "update-ref", "HEAD", target, source], cwd=project, capture_output=True)
            assert other.returncode != 0 and _git(project, "rev-parse", "HEAD") == source
            if target == env.base:
                (project / "src/app.py").write_text("operator edit")
        return result

    monkeypatch.setattr(integrator, "_git", after_write)
    assert _apply(env)["ok"]
    result = _rollback(env)
    assert transitions == [(env.base, tip), (tip, env.base)]
    assert not result["ok"] and "src/app.py" in str(result)
    assert _values(env.repo) == ("VALUE = 1", "operator edit")
    assert env.ledger.get_run(RUN)["applied_state"] == "rolling_back"


def _interrupt(env, operation, point):
    """Kill a real subprocess without running Python cleanup; Git sees EOF on the prepared ref transaction."""
    script = dedent("""
        import os
        import sys
        from oh_bros.paths import resolve_paths
        from oh_bros.storage.sqlite_ledger import Ledger
        from oh_bros.workspace import integrator

        run, operation, point = sys.argv[1:]
        ledger = Ledger(resolve_paths().db_path)
        save, git = ledger.set_run_applied, integrator._git

        def record(*args, **kwargs):
            if point == "after-ref" and kwargs["applied_state"] in ("applied", "rolled_back"):
                os._exit(86)
            save(*args, **kwargs)
            if point == "before-tree" and kwargs["applied_state"] in ("applying", "rolling_back"):
                os._exit(86)

        def stop_after_tree(cwd, *args, **kwargs):
            result = git(cwd, *args, **kwargs)
            if point == "after-tree" and args[:3] == ("read-tree", "-u", "-m"):
                os._exit(86)
            return result

        integrator._git = stop_after_tree
        ledger.set_run_applied = record
        if operation == "apply":
            print(integrator.apply_run_to_main(run, mode="apply", ledger=ledger))
        else:
            print(integrator.rollback_run(run, ledger=ledger))
    """)
    child = subprocess.run([sys.executable, "-B", "-c", script, RUN, operation, point], capture_output=True, timeout=60)
    assert child.returncode == 86, (child.stdout, child.stderr)
    expected = "applying" if operation == "apply" else "rolling_back"
    assert env.ledger.get_run(RUN)["applied_state"] == expected


@pytest.mark.parametrize("operation,retry", [("apply", "apply"), ("apply", "rollback"), ("rollback", "rollback")])
@pytest.mark.parametrize("point", ["before-tree", "after-tree", "after-ref"])
def test_recover_git_transition_preserves_unrelated_changes(delivery, operation, retry, point):
    env, tip = delivery
    repo = env.repo
    local = repo / "notes.txt"
    local.write_text("staged")
    _git(repo, "add", "notes.txt")
    local.write_text("unstaged")
    if operation == "rollback":
        assert _apply(env)["ok"]
    _interrupt(env, operation, point)
    tree_applied = (operation == "apply") == (point != "before-tree")
    head_applied = (operation == "apply") == (point == "after-ref")
    assert _git(repo, "rev-parse", "HEAD") == (tip if head_applied else env.base)
    assert _values(repo) == (("VALUE = 2" if tree_applied else "VALUE = 1"),) * 2

    result = _apply(env) if retry == "apply" else _rollback(env)
    assert result["ok"], result
    assert env.ledger.get_run(RUN)["applied_state"] == ("applied" if retry == "apply" else "rolled_back")
    assert _git(repo, "rev-parse", "HEAD") == (tip if retry == "apply" else env.base)
    assert _values(repo) == (("VALUE = 2" if retry == "apply" else "VALUE = 1"),) * 2
    assert _git(repo, "show", ":notes.txt") == "staged" and local.read_text() == "unstaged"


@pytest.mark.parametrize("edit", ["index", "worktree"])
def test_interrupted_apply_preserves_operator_edits_and_remains_recoverable(delivery, edit):
    env, _ = delivery
    repo = env.repo
    _interrupt(env, "apply", "after-tree")
    app = repo / "src/app.py"
    app.write_text("operator edit")
    if edit == "index":
        _git(repo, "add", "src/app.py")
        app.write_text("VALUE = 2\n")
    before = _values(repo)
    for action in (_apply, _rollback):
        result = action(env)
        assert not result["ok"] and "src/app.py" in str(result), result
        assert _values(repo) == before and _git(repo, "rev-parse", "HEAD") == env.base
        assert env.ledger.get_run(RUN)["applied_state"] == "applying"
    app.write_text("VALUE = 2\n")
    _git(repo, "add", "src/app.py")
    assert _rollback(env)["ok"]
    assert _values(repo) == ("VALUE = 1", "VALUE = 1")
