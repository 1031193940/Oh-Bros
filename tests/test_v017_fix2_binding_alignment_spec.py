"""Verification and replay must independently reproduce the same v2 binding."""

import hashlib
import json
import sys
from pathlib import Path

import pytest
import test_v017_obs_reuse_hydrated_git_spec as hydrated

from oh_bros.contracts import VERIFICATION_VERSION, ProjectContract, VerificationBinding
from oh_bros.quality import review_replay
from oh_bros.quality.binding import build_integration_verification_binding, hydration_extra_env
from oh_bros.workspace import hydrate, integrator as hub


def test_v2_binding_matches_legacy_digest():
    def digest(*parts):
        return hashlib.sha256(json.dumps(parts, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    contract = ProjectContract()
    plugins = [("z", "z.plugin", "1"), ("a", "a.plugin", "2")]
    env = {"PATH": "<WORKTREE>/bin"}
    locks = {"uv.lock": None}
    inputs = dict(
        run_id="legacy", git_state=None, intent_revision=3, verify_gen=4, writers=[], logical=[],
        frozen_paths=["tests"], allowed_updates=[], contract=contract, adjudications=[],
        diff_sha256="a" * 64, tree_fingerprint="b" * 64, frozen_dir_digest="c" * 64,
        canonical_env=env, plugins=plugins, lockfiles=locks,
    )
    binding = build_integration_verification_binding(**inputs, contract_sha256="")
    legacy = dict(
        run_id="legacy", state_id=f"manifest-sha256:{'a' * 64}:tree-sha256:{'b' * 64}",
        intent_revision=3, spec_digest=digest([]),
        effective_spec_digest=digest(digest([]), [], ["tests"], [], contract.verification.model_dump(mode="json")),
        contract_sha256=digest(contract.model_dump(mode="json")),
        review_policy_digest=digest(contract.review.model_dump(mode="json"), []),
        diff_sha256="a" * 64, tree_fingerprint="b" * 64, frozen_dir_digest="c" * 64,
        environment_digest=digest(sys.version, sys.platform, sys.executable, env, sorted(plugins),
                                  contract.verification.model_dump(), locks),
        verification_version=2, verify_gen=4,
    )
    assert VERIFICATION_VERSION == 2
    assert VerificationBinding.model_config["extra"] == "forbid"
    assert len(VerificationBinding.model_fields) == 13
    assert binding.model_dump() == legacy
    assert binding.binding_sha256 == hashlib.sha256(
        json.dumps(legacy, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    with pytest.raises(ValueError, match="^unreadable_project_contract$"):
        build_integration_verification_binding(**inputs, contract_sha256="unreadable")


def _collect(ctx, contract):
    return hub.collect_integration_observations(
        ctx["db"], ctx["db"].get_run(ctx["run_id"]), ctx["run_dir"], ctx["int_wt"], None,
        ctx["state_id"], ctx["spec_digest"], contract, review_replay.parse_approved_check_specs(ctx["meta"]), ["unit"],
    )


def test_isolated_rust_hydration_reuses_exact_binding(tmp_path, monkeypatch):
    def install(monkeypatch, **_kwargs):
        dirs = []

        def real_hydrate(**kwargs):
            dirs.append(kwargs["work_dir"])
            hydrated._create_fake_venv(kwargs["work_dir"])
            return hydrate.hydrate_workspace(**kwargs)

        monkeypatch.setattr(hub, "hydrate_workspace", real_hydrate)
        return dirs

    monkeypatch.setattr(hydrated, "_install_fake_hydrate", install)
    monkeypatch.delenv("CARGO_TARGET_DIR", raising=False)
    ctx = hydrated._setup_hydrated_git_run(tmp_path, monkeypatch, extra_files={"Cargo.toml": "[workspace]\n"})
    path = ctx["run_dir"] / "integration" / "hydration" / "hydration_manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    assert "CARGO_TARGET_DIR" in manifest["extra_env_keys"]
    db, rid = ctx["db"], ctx["run_id"]
    obs, = db.list_integration_observations(
        rid, state_id=ctx["state_id"], spec_digest=ctx["spec_digest"], verify_gen=db.get_integration_verify_gen(rid),
    )
    binding = VerificationBinding.model_validate_json(obs["binding_json"])
    contract = hub.load_project_contract(ctx["repo"])
    assert _collect(ctx, contract)["unit"]["binding_sha256"] == binding.binding_sha256
    receipts, calls = hydrated._run_review_replay(ctx, monkeypatch, summary="Independent review.")
    assert not calls and len(receipts) == 1
    assert receipts[0].source == "integration_observation"
    assert receipts[0].binding_sha256 == binding.binding_sha256

    manifest["extra_env_keys"] = []
    path.write_text(json.dumps(manifest), encoding="utf-8")
    assert _collect(ctx, contract) == {}
    manifest["extra_env_keys"] = ["UNKNOWN"]
    path.write_text(json.dumps(manifest), encoding="utf-8")
    assert _collect(ctx, contract) == {}


def test_pinned_env_values(tmp_path):
    env = {"CARGO_TARGET_DIR": str(tmp_path / ".oh-bros-cargo-target"), "RUSTC_WRAPPER": "sccache"}
    assert hydration_extra_env({"extra_env_keys": sorted(env)}, tmp_path) == env
    assert hydration_extra_env({"extra_env": {"CUSTOM": "pinned"}}, tmp_path) == {"CUSTOM": "pinned"}
    with pytest.raises(ValueError):
        hydration_extra_env({"extra_env": {"CUSTOM": 1}}, tmp_path)


@pytest.mark.parametrize("during_hydration", [False, True])
def test_unreadable_contract_fails_closed(tmp_path, monkeypatch, during_hydration):
    ctx = hydrated._setup_hydrated_git_run(tmp_path, monkeypatch)
    db, rid = ctx["db"], ctx["run_id"]
    contract = hub.load_project_contract(ctx["repo"])
    assert "unit" in _collect(ctx, contract)
    read_bytes = Path.read_bytes

    def deny_contract(path):
        if path == ctx["repo"] / ".oh-bros.yaml":
            raise PermissionError("unreadable")
        return read_bytes(path)

    monkeypatch.setattr(Path, "read_bytes", deny_contract)
    assert hub.compute_contract_sha256(ctx["repo"]) == "unreadable"
    assert _collect(ctx, contract) == {}
    if during_hydration:
        monkeypatch.setattr(Path, "read_bytes", read_bytes)
        original = hub.hydrate_workspace

        def revoke_access(**kwargs):
            result = original(**kwargs)
            monkeypatch.setattr(Path, "read_bytes", deny_contract)
            return result

        monkeypatch.setattr(hub, "hydrate_workspace", revoke_access)
    outcome = hub.IntegrationOutcome(integration_worktree=str(ctx["int_wt"]))
    hub._verify_integration(db.get_run(rid), db, outcome, ctx["run_dir"], batch_mode=True, paths=ctx["paths"])
    assert outcome.verification_passed is False
    assert outcome.verification_detail == "unreadable_project_contract"
    assert outcome.verification_runs_count == 0
    assert not (ctx["run_dir"] / "integration" / "proof.json").exists()
    row = db.get_integration_verification(rid, integration_state_id=ctx["state_id"], spec_digest=ctx["spec_digest"])
    assert not row["passed"] and "unreadable_project_contract" in row["detail"]
