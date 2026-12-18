"""Offline controls for registered governance experiments and instant rollback."""

import json
import shutil
import sys
from types import SimpleNamespace

import pytest
import yaml

from oh_bros import bench, cli, mcp_server
from oh_bros.contracts import ContextBudgetConfig, load_context_budget_config, resolve_effective_context_policy
from oh_bros.execution.context_budget import ContextBudgetMachine, decide_continuation
from oh_bros.storage.host_context import get_host_projection_bytes


def test_off_observer_counts_real_utf8_without_changing_payload(tmp_path, monkeypatch):
    paths = SimpleNamespace(data_dir=tmp_path)
    config = ContextBudgetConfig(mode="off")
    payload = '{"状态":"已完成"}'
    monkeypatch.delenv("OH_BROS_OBSERVE_HOST_PROJECTION", raising=False)
    assert mcp_server._projection_output(paths, "r", "status", payload, config) == payload
    assert get_host_projection_bytes(paths, "r") == {}
    monkeypatch.setenv("OH_BROS_OBSERVE_HOST_PROJECTION", "1")
    for channel in ("status", "artifact", "hook_inject"):
        assert mcp_server._projection_output(paths, "r", channel, payload, config) == payload
    size = len(payload.encode("utf-8"))
    counts = get_host_projection_bytes(paths, "r")
    assert counts == dict(status=size, artifact=size, hook_inject=size, total=3 * size)


@pytest.fixture
def manifest():
    return dict(version=1, baseline_arm="A", candidate_arms=list("BCDE"), source_commit="a" * 40,
                config_sha256="b" * 64, tasks=[
                    dict(pair_id=f"p{number}", delivery_unit_id=f"u{number}", kind="report", stratum="cold",
                         fixture_id=f"f{number}", agent_id="worker", model="test") for number in range(24)
                ])


def test_manifest_closed_schema_and_bounded_input(tmp_path, manifest):
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    assert bench.load_governance_manifest(path) == manifest
    config = tmp_path / "manifest.yaml"
    config.write_text(yaml.safe_dump(manifest), encoding="utf-8")
    assert bench.load_governance_manifest(config) == manifest
    config.write_text(yaml.safe_dump(manifest) + "version: 1\n", encoding="utf-8")
    with pytest.raises(ValueError, match="duplicate"):
        bench.load_governance_manifest(config)
    for key in ("cmd", "command", "shell", "baseline_command", "candidate_command", "argv", "env"):
        for target in (manifest, manifest["tasks"][0]):
            target[key] = "ignored"
            path.write_text(json.dumps(manifest), encoding="utf-8")
            with pytest.raises(ValueError):
                bench.load_governance_manifest(path)
            del target[key]
    for override in (dict(version=True), dict(tasks=[]), dict(baseline_arm="B"), dict(source_commit=" "),
                     dict(candidate_arms=["A"]), dict(candidate_arms=["B", "B"]), dict(config_sha256=None)):
        path.write_text(json.dumps({**manifest, **override}), encoding="utf-8")
        with pytest.raises(ValueError):
            bench.load_governance_manifest(path)
    path.write_bytes(b" " * (8 * 1024 * 1024 + 1))
    with pytest.raises(ValueError, match="8 MiB"):
        bench.load_governance_manifest(path)


def test_manifest_rejects_link(tmp_path, manifest, monkeypatch):
    path = tmp_path / "real.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    link = tmp_path / "link.json"
    try:
        link.symlink_to(path)
    except OSError:  # Windows without symlink privileges
        shutil.copyfile(path, link)
        monkeypatch.setattr(bench, "is_reparse_or_symlink", lambda item: item == link)
    with pytest.raises(ValueError, match="symlink"):
        bench.load_governance_manifest(link)


_DRIVER = """
import json, os, sys
from pathlib import Path
arm = sys.argv[1]
task = json.load(sys.stdin)
assert (os.environ["OH_BROS_CTX_ARM_DISABLE_COMPOSER"] == "1") == (arm in "AB")
assert (os.environ["OH_BROS_OBSERVE_HOST_PROJECTION"] == "1") == (arm == "A")
mode = "off" if arm == "A" else "shadow" if arm in "BC" else "enforce"
config = (Path(os.environ["OH_BROS_CONFIG_DIR"]) / "preferences.yaml").read_text().replace("'", "")
assert "mode: " + mode in config
assert "allow_write_fresh_reuse: " + str(arm == "E").lower() in config
print(json.dumps(dict(
    arm=arm, root=str(Path.cwd()), host_status_bytes=100 if arm == "A" else 25,
    peak_input_tokens=100 if arm == "A" else 70, wall_clock_s=10,
    security_gate_regressions=0, blocker_critical_leaks=0, promotion_evidence_complete=True,
    attempts=[dict(delivery_unit_id=task["delivery_unit_id"], agent_tokens=9, host_tokens=1,
                   access="read_only", report_state="accepted")])))
"""


def test_registered_trials_and_offline_replay(tmp_path, manifest, monkeypatch, capsys):
    # Stub only Git materialization. Exercise scheduling, child processes, config and the actual gates.
    def workspace(base, pair, name, source, config):
        arm = bench.PairedArmEnv(base / pair / name)
        arm.repo.mkdir(parents=True)
        shutil.copytree(config, arm.root / "config")
        return arm

    monkeypatch.setattr(bench, "create_isolated_arm_workspace", workspace)
    monkeypatch.setattr(bench, "_run_git", lambda *args: None)
    monkeypatch.setenv("OH_BROS_CTX_ARM_DISABLE_COMPOSER", "1")
    config = tmp_path / "config"
    config.mkdir()
    result = bench.run_context_governance_ablation(
        manifest, base_dir=tmp_path / "arms", source_repo=tmp_path, config_baseline_dir=config,
        driver_factory=lambda arm: [sys.executable, "-I", "-S", "-c", _DRIVER, arm], bootstrap_samples=10,
    )
    assert not (config / "preferences.yaml").exists()
    assert result["overall_recommended_mode"] == "enforce", result["strict_ablation"]
    roots = set()
    for arm in "BCDE":
        trials = result["arms"][arm]["trials"]
        assert len(trials) == 24
        for pair in trials:
            assert pair["baseline"]["arm"] == "A" and pair["candidate"]["arm"] == arm
            roots.add(pair["baseline"]["root"])
    assert len(roots) == 96
    path = tmp_path / "evidence.json"
    args = ["bench", "--suite", "paired", "--governance-evidence", str(path)]
    path.write_text(json.dumps(result), encoding="utf-8")
    assert cli.main(args) == 0
    assert json.loads(capsys.readouterr().out)["overall_recommended_mode"] == "enforce"
    candidate = result["arms"]["E"]
    for target, key, invalid in (
        (candidate["candidate"], "totals", {"host_status_bytes": 1}),
        (candidate["trials"][0]["baseline"], "promotion_evidence_complete", None),
        (candidate["candidate"], "promotion_evidence_complete", None),
        (candidate["trials"][0], "model", "different"),
    ):
        before = target.pop(key, None)
        if invalid is not None:
            target[key] = invalid
        path.write_text(json.dumps(result), encoding="utf-8")
        replay = bench.evaluate_governance_evidence_file(path)
        assert not replay["ok"] and replay["overall_recommended_mode"] == "shadow" and replay["blocking_reasons"]
        target.pop(key, None)
        if before is not None:
            target[key] = before
    for name in ("baseline", "candidate"):
        candidate[name].update(accepted_reports=0, accepted_report_rate=0)
        for pair in candidate["trials"]:
            pair[name]["attempts"][0]["report_state"] = "rejected"
    path.write_text(json.dumps(result), encoding="utf-8")
    assert cli.main(args) == 0
    replay = json.loads(capsys.readouterr().out)
    assert replay["overall_recommended_mode"] == "shadow" and replay["ok"]
    assert "candidate_absolute_success_rate" in replay["blocking_reasons"]


def test_cli_refuses_accidental_live_or_invalid_evidence(tmp_path, capsys):
    manifest = ["--governance-manifest", "absent.json"]
    path = tmp_path / "bad.json"
    evidence = ["--governance-evidence", str(path)]
    paired = ["bench", "--suite", "paired"]
    assert cli.main(paired + manifest) == 2
    assert cli.main(paired + manifest + evidence + ["--live"]) == 2
    assert cli.main(["bench", *evidence]) == 2
    for raw in (None, "{", "[]", "{}"):
        if raw:
            path.write_text(raw, encoding="utf-8")
        assert cli.main(paired + evidence) == 1
        result = json.loads(capsys.readouterr().out)
        assert not result["ok"] and result["overall_recommended_mode"] == "shadow" and result["blocking_reasons"]


def test_cli_live_route_uses_fixed_driver_and_protects_readonly_output(tmp_path, manifest, monkeypatch, capsys):
    source = tmp_path / "manifest.json"
    output = tmp_path / "evidence.json"
    source.write_text(json.dumps(manifest), encoding="utf-8")
    calls = []

    def record(registered, *, driver_factory, target_arm, **kwargs):
        assert registered == manifest and target_arm == "D"
        assert driver_factory("A") == cli._governance_driver("A")
        calls.append(target_arm)
        return {"ok": True, "overall_recommended_mode": "shadow"}

    monkeypatch.setattr(bench, "_run_git", lambda *args: SimpleNamespace(stdout=manifest["source_commit"]))
    monkeypatch.setattr(bench, "run_context_governance_ablation", record)
    args = ["bench", "--suite", "paired", "--live", "--governance-manifest", str(source),
            "--target-arm", "D", "--output", str(output)]
    assert cli.main(args) == 0
    saved = output.read_text(encoding="utf-8")
    assert json.loads(saved) == json.loads(capsys.readouterr().out)
    output.chmod(0o444)
    try:
        assert cli.main(args) != 0
        assert output.read_text(encoding="utf-8") == saved and calls == ["D"]
    finally:
        output.chmod(0o644)


@pytest.mark.parametrize("mode", ["shadow", "off"])
def test_rollback_reloads_and_preserves_unavailable_resume_verification(tmp_path, mode):
    paths = SimpleNamespace(config_dir=tmp_path)
    preferences = tmp_path / "preferences.yaml"
    budget = dict(mode="enforce", worker=dict(allow_write_fresh_reuse=True))

    def reload():
        preferences.write_text(yaml.safe_dump({"context_budget": budget}), encoding="utf-8")
        config = load_context_budget_config(paths)
        return resolve_effective_context_policy(config, agent_id="worker", access="write").to_budget_config(config)

    args = dict(session_mode="resume", is_read_only=False, is_blind_review=False, adapter_supports_resume=True,
                resume_sid="sid", delta_fits=True, worktree_exists=True, previous_pressure_state="critical",
                previous_confidence="reported_window")
    assert decide_continuation(reload(), **args).prompt_mode == "fresh_epoch"
    budget.update(mode=mode, worker=dict(allow_write_fresh_reuse=False), rollout=dict(enforce=[], write_fresh_reuse=[]))
    config = reload()
    assert config.mode == mode and not config.worker.allow_write_fresh_reuse
    assert decide_continuation(config, **args).session_action == "resume"
    for read_only in (True, False):
        decision = ContextBudgetMachine(config).observe(peak_input_tokens=99, context_size=100,
            confidence="reported_window", visible_history_bytes=0, is_read_only=read_only)
        assert not decision.prefer_fresh_epoch and not decision.allow_abort
    args["resume_sid"] = None
    fallback = decide_continuation(config, **args)
    assert fallback.reason == "resume_unavailable" and fallback.workspace_action == "reuse_verified"
