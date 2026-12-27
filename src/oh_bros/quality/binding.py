"""Canonical verification inputs shared by integration checks and observation replay."""

from __future__ import annotations

import hashlib
import json
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from oh_bros.contracts import VERIFICATION_VERSION, LogicalCheck, ProjectContract, TaskBrief, VerificationBinding


def full_digest(*parts: Any) -> str:
    return hashlib.sha256(json.dumps(parts, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def build_integration_verification_binding(
    *,
    run_id: str,
    git_state: str | None,
    intent_revision: int,
    verify_gen: int,
    writers: Sequence[tuple[Mapping[str, Any], TaskBrief]],
    logical: Sequence[LogicalCheck],
    frozen_paths: Sequence[str],
    allowed_updates: Sequence[str],
    contract: ProjectContract,
    contract_sha256: str,
    adjudications: Sequence[Mapping[str, Any]],
    diff_sha256: str,
    tree_fingerprint: str,
    frozen_dir_digest: str,
    canonical_env: Mapping[str, str],
    plugins: Sequence[tuple[str, str, str]],
    lockfiles: Mapping[str, str | None],
) -> VerificationBinding:
    """Bind independently captured inputs using the original v2 digest ordering."""
    if contract_sha256 == "unreadable":
        raise ValueError("unreadable_project_contract")
    spec = full_digest([(task["task_id"], brief.model_dump(mode="json")) for task, brief in writers])
    return VerificationBinding(
        run_id=run_id,
        state_id=git_state if git_state is not None else f"manifest-sha256:{diff_sha256}:tree-sha256:{tree_fingerprint}",
        intent_revision=intent_revision,
        spec_digest=spec,
        effective_spec_digest=full_digest(
            spec, [check.model_dump() for check in logical], frozen_paths, allowed_updates,
            contract.verification.model_dump(mode="json"),
        ),
        contract_sha256=contract_sha256 or full_digest(contract.model_dump(mode="json")),
        review_policy_digest=full_digest(contract.review.model_dump(mode="json"), adjudications),
        diff_sha256=diff_sha256,
        tree_fingerprint=tree_fingerprint,
        frozen_dir_digest=frozen_dir_digest,
        environment_digest=full_digest(
            sys.version, sys.platform, sys.executable, canonical_env, sorted(plugins),
            contract.verification.model_dump(), lockfiles,
        ),
        verification_version=VERIFICATION_VERSION,
        verify_gen=verify_gen,
    )


def hydration_extra_env(manifest: object, tree: Path) -> dict[str, str]:
    """Recover binding inputs only. Never inject manifest data into a subprocess."""
    if not isinstance(manifest, dict):
        raise ValueError("invalid_hydration_manifest")
    if "extra_env" in manifest:
        env = manifest["extra_env"]
        if not isinstance(env, dict) or not all(isinstance(v, str) for v in env.values()):
            raise ValueError("invalid_hydration_env")
        if "extra_env_keys" in manifest and manifest["extra_env_keys"] != sorted(env):
            raise ValueError("inconsistent_hydration_env")
        return dict(env)

    # hydrate_workspace records only the sorted keys. Reconstruct its deterministic
    # Rust overrides without consulting today's PATH or guessing any unknown values.
    keys = manifest.get("extra_env_keys", [])
    if keys == []:
        return {}
    if keys not in (["CARGO_TARGET_DIR"], ["CARGO_TARGET_DIR", "RUSTC_WRAPPER"]):
        raise ValueError("unknown_hydration_env")
    result = {"CARGO_TARGET_DIR": str(tree / ".oh-bros-cargo-target")}
    if "RUSTC_WRAPPER" in keys:
        result["RUSTC_WRAPPER"] = "sccache"
    return result
