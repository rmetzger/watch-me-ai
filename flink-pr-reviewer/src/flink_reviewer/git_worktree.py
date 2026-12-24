"""Isolated read-only historical git checkout helpers for evaluating commits."""

from __future__ import annotations

import shutil
import subprocess
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class CommitInfo:
    sha: str
    parent_sha: str
    subject: str
    body: str
    diff: str
    changed_files: list[str]


def _run_git(repo: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
        errors="replace",
    )
    return proc.stdout


def verify_commit_exists(repo: Path, sha: str) -> None:
    """Raise ValueError if ``sha`` is not present as a commit in ``repo``."""
    proc = subprocess.run(
        ["git", "-C", str(repo), "cat-file", "-t", sha],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0 or proc.stdout.strip() != "commit":
        raise ValueError(f"Commit {sha} not found in repository {repo}")


def read_commit_info(
    repo: Path,
    sha: str,
    parent_sha: str,
    *,
    max_diff_chars: int = 120_000,
) -> CommitInfo:
    """Extract commit message, changed files, and unified diff from local git."""
    verify_commit_exists(repo, sha)
    verify_commit_exists(repo, parent_sha)

    subject = _run_git(repo, "show", "--no-patch", "--format=%s", sha).strip()
    body = _run_git(repo, "show", "--no-patch", "--format=%b", sha).strip()
    changed_files = [
        line.strip()
        for line in _run_git(repo, "diff", "--name-only", parent_sha, sha).splitlines()
        if line.strip()
    ]
    diff = _run_git(repo, "diff", parent_sha, sha)
    if len(diff) > max_diff_chars:
        diff = (
            diff[:max_diff_chars] + f"\n... [diff truncated at {max_diff_chars} chars; "
            f"run `git diff {parent_sha}..HEAD` in the checkout for full diff]\n"
        )
    return CommitInfo(
        sha=sha,
        parent_sha=parent_sha,
        subject=subject,
        body=body,
        diff=diff,
        changed_files=changed_files,
    )


@contextmanager
def isolated_checkout(
    repo: Path,
    sha: str,
    parent_sha: str | None = None,
    *,
    base_dir: Path | None = None,
) -> Iterator[Path]:
    """Create a unique standalone shallow clone containing only ``parent_sha..sha``.

    Unlike ``git worktree add``, this does not share refs or the object database
    with ``repo``, so future commits/fixes/reverts cannot be inspected via
    ``git log --all`` or ``git show``. By default the checkout is created in the
    OS temp directory outside the harness repo so no ancestor ``CLAUDE.md`` or
    evaluation files are inherited.
    """
    repo_resolved = repo.resolve()
    verify_commit_exists(repo_resolved, sha)
    if parent_sha is not None:
        verify_commit_exists(repo_resolved, parent_sha)

    if base_dir is not None:
        base_dir.mkdir(parents=True, exist_ok=True)
    checkout_dir = Path(
        tempfile.mkdtemp(
            prefix=f"flink-eval-{sha[:12]}-",
            dir=str(base_dir) if base_dir is not None else None,
        )
    ).resolve()

    try:
        _run_git(checkout_dir, "init", "-q")
        repo_uri = repo_resolved.as_uri()
        upload_pack = "git -c uploadpack.allowAnySHA1InWant=true upload-pack"
        _run_git(
            checkout_dir,
            "fetch",
            "-q",
            f"--upload-pack={upload_pack}",
            "--no-tags",
            "--depth=2",
            repo_uri,
            sha,
        )
        if parent_sha is not None:
            check_parent = subprocess.run(
                ["git", "-C", str(checkout_dir), "cat-file", "-t", parent_sha],
                capture_output=True,
                text=True,
            )
            if check_parent.returncode != 0:
                _run_git(
                    checkout_dir,
                    "fetch",
                    "-q",
                    f"--upload-pack={upload_pack}",
                    "--no-tags",
                    "--depth=1",
                    repo_uri,
                    parent_sha,
                )
        _run_git(checkout_dir, "checkout", "-q", "--detach", sha)
        # Erase FETCH_HEAD so the local source repository path is not exposed.
        fetch_head = checkout_dir / ".git" / "FETCH_HEAD"
        fetch_head.unlink(missing_ok=True)
        yield checkout_dir
    finally:
        shutil.rmtree(checkout_dir, ignore_errors=True)
