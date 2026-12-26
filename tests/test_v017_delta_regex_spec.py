"""Regression tests for narrowed delta re-review sensitivity detection (OB-F-229BCC8A)."""

from __future__ import annotations

import pytest

from oh_bros.contracts import RiskLevel
from oh_bros.quality.review_orchestrator import (
    _is_sensitive_delta_diff_line,
    _is_sensitive_delta_path,
    _is_unified_diff_header_pair,
    _iter_delta_diff_content_lines,
    check_delta_rereview_eligibility,
)


def _check_delta(
    *,
    files: list[str],
    diff: str,
    protected_paths: list[str] | None = None,
) -> bool:
    decision = check_delta_rereview_eligibility(
        round_index=1,
        prev_spec_digest="spec-1",
        cur_spec_digest="spec-1",
        prev_files=files,
        delta_files=files,
        delta_loc=2,
        prev_findings_count=1,
        prev_was_full_unsharded=True,
        delta_diff_text=diff,
        prev_risk=RiskLevel.MEDIUM,
        protected_paths=protected_paths or (),
    )
    return decision.eligible


@pytest.mark.parametrize(
    "path",
    [
        "tests/test_feature_spec.py",
        "tests/test_v017_delta_regex_spec.py",
        "src/spec_name.py",
        "src/author.py",
        "src/authors.py",
        "src/authored.py",
        "src/authoring.py",
        "src/authorship.py",
        "src/author_name.py",
        "src/authorName.py",
        "src/coAuthor.py",
        "src/AuthorProfile.py",
        "src/AUTHOR_ID.py",
        "src/AUTHORS.py",
        "src/unauthored.py",
        "src/ctx.py",
        "src/my_ctx.py",
        "src/MyContext.py",
        "src/myCtx.py",
        "src/CTXHelper.py",
        "src/commitment.py",
        "src/beginning.py",
        "src/schematic.py",
        "src/subcontract.py",
    ],
)
def test_non_sensitive_paths_stay_eligible(path: str) -> None:
    assert not _is_sensitive_delta_path(path)
    diff = (
        f"diff --git a/{path} b/{path}\n"
        f"--- a/{path}\n"
        f"+++ b/{path}\n"
        "@@ -1 +1 @@\n"
        "-value = 1\n"
        "+value = 2\n"
    )
    assert _check_delta(files=[path], diff=diff)


@pytest.mark.parametrize(
    "line",
    [
        "author = 'alice'",
        "authors = ['alice', 'bob']",
        "authored = True",
        "authoring = False",
        "authorship = 'team'",
        "author_name = 'alice'",
        "authorName = 'alice'",
        "coAuthor = 'bob'",
        "coAuthored = True",
        "AUTHOR = 'alice'",
        "AUTHORS = ()",
        "AUTHORED = True",
        "AUTHORING = False",
        "AUTHORSHIP = 'team'",
        "AUTHOR_NAME = 'alice'",
        "ctx = get_context()",
        "class MyContext:",
        "myCtx = build()",
        "CTX = 1",
        "spec_name = 'delta'",
        "from tests.test_delta_spec import helper",
        "uncommitted_count = 0",
        "commitment = 'high'",
        "beginning = 0",
        "schematic = {'a': 1}",
    ],
)
def test_non_sensitive_diff_lines_stay_eligible(line: str) -> None:
    assert not _is_sensitive_delta_diff_line(line)
    path = "src/helper.py"
    diff = (
        f"diff --git a/{path} b/{path}\n"
        f"--- a/{path}\n"
        f"+++ b/{path}\n"
        "@@ -1 +1 @@\n"
        "-x = 1\n"
        f"+{line}\n"
    )
    assert _check_delta(files=[path], diff=diff)


def test_unified_diff_headers_are_skipped_with_and_without_git_headers() -> None:
    # 1. Standard git diff with sensitive label in tab-separated header suffix.
    git_diff = (
        "diff --git a/src/helper.py b/src/helper.py\n"
        "--- a/src/helper.py\t2026-01-01 (pre-commit)\n"
        "+++ b/src/helper.py\t2026-01-01 (post-commit)\n"
        "@@ -1 +1 @@\n"
        "-x = 1\n"
        "+x = 2\n"
    )
    assert _iter_delta_diff_content_lines(git_diff, ["src/helper.py"]) == ["x = 1", "x = 2"]
    assert _check_delta(files=["src/helper.py"], diff=git_diff)

    # 2. Single-file plain unified diff without `diff --git`.
    plain_single = (
        "--- a/src/helper.py\t2026-01-01 (commit)\n"
        "+++ b/src/helper.py\t2026-01-01 (commit)\n"
        "@@ -1 +1 @@\n"
        "-x = 1\n"
        "+x = 2\n"
    )
    assert _iter_delta_diff_content_lines(plain_single, ["src/helper.py"]) == ["x = 1", "x = 2"]
    assert _check_delta(files=["src/helper.py"], diff=plain_single)

    # 3. Multi-file plain unified diff without `diff --git` headers.
    plain_multi = (
        "--- a/src/one.py\t2026-01-01 (commit)\n"
        "+++ b/src/one.py\t2026-01-01 (commit)\n"
        "@@ -1 +1 @@\n"
        "-x = 1\n"
        "+x = 2\n"
        "--- a/src/two.py\t2026-01-01 (begin)\n"
        "+++ b/src/two.py\t2026-01-01 (begin)\n"
        "@@ -1 +1 @@\n"
        "-y = 1\n"
        "+y = 2\n"
    )
    assert _iter_delta_diff_content_lines(plain_multi, ["src/one.py", "src/two.py"]) == [
        "x = 1",
        "x = 2",
        "y = 1",
        "y = 2",
    ]
    assert _check_delta(files=["src/one.py", "src/two.py"], diff=plain_multi)

    # 4. Direct checks of `_is_unified_diff_header_pair`.
    assert _is_unified_diff_header_pair(
        "--- a/src/one.py",
        "+++ b/src/one.py",
        delta_file_set={"src/one.py"},
        has_git_header=True,
        in_hunk=False,
    )
    assert not _is_unified_diff_header_pair(
        "--- a/src/one.py",
        "+++ b/src/one.py",
        delta_file_set={"src/one.py"},
        has_git_header=True,
        in_hunk=True,
    )
    assert _is_unified_diff_header_pair(
        "--- a/src/two.py",
        "+++ b/src/two.py",
        delta_file_set={"src/one.py", "src/two.py"},
        has_git_header=False,
        in_hunk=True,
    )
    assert not _is_unified_diff_header_pair(
        "--- db.commit()",
        "+++ db.begin()",
        delta_file_set={"src/one.py"},
        has_git_header=False,
        in_hunk=False,
    )


def test_in_hunk_and_hunkless_triple_prefix_lines_are_still_inspected() -> None:
    # 1. In-hunk `--- ` / `+++ ` code lines inside a git diff must be inspected.
    in_hunk_git = (
        "diff --git a/src/helper.py b/src/helper.py\n"
        "--- a/src/helper.py\n"
        "+++ b/src/helper.py\n"
        "@@ -1,2 +1,2 @@\n"
        "--- db.commit()\n"
        "+++ db.begin()\n"
    )
    assert _iter_delta_diff_content_lines(in_hunk_git, ["src/helper.py"]) == [
        "-- db.commit()",
        "++ db.begin()",
    ]
    assert not _check_delta(files=["src/helper.py"], diff=in_hunk_git)

    # 2. In-hunk code lines that mimic `--- a/<file>` / `+++ b/<file>` inside a git diff are NOT skipped.
    in_hunk_mimic = (
        "diff --git a/src/helper.py b/src/helper.py\n"
        "--- a/src/helper.py\n"
        "+++ b/src/helper.py\n"
        "@@ -1,2 +1,2 @@\n"
        "--- a/src/helper.py\n"
        "+++ b/src/helper.py\n"
    )
    assert _iter_delta_diff_content_lines(in_hunk_mimic, ["src/helper.py"]) == [
        "-- a/src/helper.py",
        "++ b/src/helper.py",
    ]

    # 3. In-hunk `--- ` / `+++ ` right before a second hunk in a plain unified diff is still inspected.
    in_hunk_plain = (
        "--- a/src/helper.py\n"
        "+++ b/src/helper.py\n"
        "@@ -1,2 +1,2 @@\n"
        "--- db.commit()\n"
        "+++ db.begin()\n"
        "@@ -10,1 +10,1 @@\n"
        "-x = 1\n"
        "+x = 2\n"
    )
    assert not _check_delta(files=["src/helper.py"], diff=in_hunk_plain)

    # 4. Single in-hunk `+++ ` or `--- ` line is inspected.
    single_in_hunk = (
        "diff --git a/src/helper.py b/src/helper.py\n"
        "--- a/src/helper.py\n"
        "+++ b/src/helper.py\n"
        "@@ -1 +1,2 @@\n"
        "+x = 1\n"
        "+++ db.rollback()\n"
    )
    assert not _check_delta(files=["src/helper.py"], diff=single_in_hunk)

    # 5. Hunkless `+++` / `---` lines are inspected.
    for hunkless in (
        "+++ db.commit()\n",
        "--- db.begin()\n",
        "--- db.commit()\n+++ db.rollback()\n",
        "--- a/src/helper.py\tdb.commit()\n+++ b/src/helper.py\tdb.begin()\n",
    ):
        assert not _check_delta(files=["src/helper.py"], diff=hunkless), hunkless


@pytest.mark.parametrize(
    "path",
    [
        "src/auth.py",
        "src/oauth.py",
        "src/oauth2_client.py",
        "src/authed.py",
        "src/unauthed.py",
        "src/reauth.py",
        "src/deauth.py",
        "src/preauth.py",
        "src/nonauth.py",
        "src/noauth.py",
        "src/authorize.py",
        "src/Authorizer.py",
        "src/authOrDeny.py",
        "src/permissions.py",
        "src/permission_check.py",
        "src/privileges.py",
        "src/privilege.py",
        "src/acl.py",
        "src/acls.py",
        "src/ACLRule.py",
        "src/tx.py",
        "src/db_tx.py",
        "src/dbTx.py",
        "src/TXManager.py",
        "src/transaction.py",
        "src/transactions.py",
        "src/commit.py",
        "src/commits.py",
        "src/rollback.py",
        "src/db_rollback.py",
        "src/begin.py",
        "src/savepoint.py",
        "src/release_savepoint.py",
        "src/schema.py",
        "src/schemas.py",
        "src/UserSchema.py",
        "src/contract.py",
        "src/contracts.py",
        ".oh-bros.yaml",
        ".oh-bros.yml",
        "uv.lock",
        "UV.LOCK",
        "poetry.lock",
        "setup.py",
    ],
)
def test_genuine_sensitive_paths_remain_rejected(path: str) -> None:
    diff = (
        f"diff --git a/{path} b/{path}\n"
        f"--- a/{path}\n"
        f"+++ b/{path}\n"
        "@@ -1 +1 @@\n"
        "-x = 1\n"
        "+x = 2\n"
    )
    assert not _check_delta(files=[path], diff=diff)


@pytest.mark.parametrize(
    "line",
    [
        "auth = verify(user)",
        "oauth = OAuthClient()",
        "authed = is_authed()",
        "unauthed = not user",
        "reauth_required = True",
        "authorize_user(u)",
        "unauthorized = 401",
        "authOrDeny = True",
        "permissions = ['admin']",
        "has_permission = check()",
        "privileges = drop()",
        "acl = load_acl()",
        "acls = []",
        "ACLCheck()",
        "tx = conn.start()",
        "dbTx = open_one()",
        "TXManager()",
        "transaction = start()",
        "db.commit()",
        "commits = flush()",
        "db.rollback()",
        "myRollback()",
        "conn.execute('BEGIN')",
        "conn.execute('SAVEPOINT sp1')",
        "schema = load_schema()",
        "schemas = []",
        "contract = load_contract()",
        "contracts = []",
        "sql = '/* ... */ cOmMiT'",
        "sql = 'SELECT 1\\n bEgIn'",
        "sql = 'SELECT 1\\nbEgIn'",
        "sql = 'SELECT 1\\r\\ncOmMiT'",
        "sql = 'SELECT 1\\tbEgIn'",
    ],
)
def test_genuine_sensitive_diff_lines_remain_rejected(line: str) -> None:
    assert _is_sensitive_delta_diff_line(line)
    path = "src/helper.py"
    diff = (
        f"diff --git a/{path} b/{path}\n"
        f"--- a/{path}\n"
        f"+++ b/{path}\n"
        "@@ -1 +1 @@\n"
        "-x = 1\n"
        f"+{line}\n"
    )
    assert not _check_delta(files=[path], diff=diff)


@pytest.mark.parametrize(
    "meta_diff",
    [
        "Binary files a/src/helper.py and b/src/helper.py differ\n",
        "diff --git a/src/helper.py b/src/helper.py\nGIT binary patch\nliteral 0\n",
        "diff --git a/src/helper.py b/src/helper.py\r\nGIT binary patch\r\nliteral 0\r\n",
        "diff --git a/src/helper.py b/src/helper.py\nnew file mode 100644\n",
        "diff --git a/src/helper.py b/src/helper.py\nold mode 100644\nnew mode 100755\n",
        "diff --git a/src/helper.py b/src/helper.py\nnew mode 100755\n",
        "diff --git a/src/old.py b/src/helper.py\nrename from src/old.py\nrename to src/helper.py\n",
    ],
)
def test_sensitive_diff_metadata_remains_rejected(meta_diff: str) -> None:
    assert not _check_delta(files=["src/helper.py"], diff=meta_diff)
