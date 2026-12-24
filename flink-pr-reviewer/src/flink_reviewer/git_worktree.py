"""Detached read-only git worktree helpers for evaluating historical commits."""

from __future__ import annotations

import shutil
import subprocess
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
            f"run `git diff {parent_sha}..HEAD` in the worktree for full diff]\n"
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
def detached_worktree(repo: Path, sha: str, base_dir: Path) -> Iterator[Path]:
    """Create a temporary detached git worktree at ``sha`` and clean it up afterward."""
    verify_commit_exists(repo, sha)
    base_dir.mkdir(parents=True, exist_ok=True)
    worktree_dir = (base_dir / f"wt-{sha[:12]}").resolve()

    if worktree_dir.exists():
        subprocess.run(
            ["git", "-C", str(repo), "worktree", "remove", "--force", str(worktree_dir)],
            capture_output=True,
        )
        if worktree_dir.exists():
            shutil.rmtree(worktree_dir, ignore_errors=True)

    _run_git(repo, "worktree", "add", "--detach", str(worktree_dir), sha)
    try:
        yield worktree_dir
    finally:
        subprocess.run(
            ["git", "-C", str(repo), "worktree", "remove", "--force", str(worktree_dir)],
            capture_output=True,
        )
        subprocess.run(
            ["git", "-C", str(repo), "worktree", "prune"],
            capture_output=True,
        )
        if worktree_dir.exists():
            shutil.rmtree(worktree_dir, ignore_errors=True)
