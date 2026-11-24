"""Local bare mirror of apache/flink (fair use: git first, fetch rarely).

- ``master`` is updated with one incremental fetch, at most every
  ``git_fetch_interval_min`` minutes (unless forced).
- A PR head is fetched only if its commit isn't in the mirror yet.
- Reviews check out into one reused worktree; they never fetch on their own.
"""

from __future__ import annotations

import json
import re
import subprocess
import time
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from flink_reviewer.config import Config


_BRANCH = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]*$")


class GitError(RuntimeError):
    pass


class Mirror:
    def __init__(self, path: Path, url: str, base_branch: str, fetch_interval_min: int) -> None:
        self.path = path
        self.url = url
        self.base_branch = base_branch
        self.fetch_interval_s = fetch_interval_min * 60
        self._state_file = path.parent / "mirror-state.json"

    @classmethod
    def from_config(cls, config: Config) -> Mirror:
        return cls(
            config.paths.cache_dir / "flink.git",
            config.upstream.git_url,
            config.upstream.base_branch,
            config.fair_use.git_fetch_interval_min,
        )

    # -- setup and sync ----------------------------------------------------

    def exists(self) -> bool:
        return (self.path / "HEAD").is_file()

    def ensure(self) -> None:
        """Clone once (bare, base branch only, full history)."""
        if self.exists():
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        _run(
            [
                "git",
                "clone",
                "--bare",
                "--single-branch",
                "--branch",
                self.base_branch,
                self.url,
                str(self.path),
            ]
        )
        self._save_state(last_base_fetch=time.time())

    def sync_base(self, *, force: bool = False) -> bool:
        """Fetch the base branch if the last fetch is older than the interval."""
        self.ensure()
        last = self._load_state().get("last_base_fetch", 0)
        if not force and time.time() - last < self.fetch_interval_s:
            return False
        refspec = f"+refs/heads/{self.base_branch}:refs/heads/{self.base_branch}"
        self.git("fetch", "--quiet", self.url, refspec)
        self._save_state(last_base_fetch=time.time())
        return True

    def ensure_pr(self, number: int, head_sha: str) -> bool:
        """Make sure the PR head commit is present. Fetches only if it's missing."""
        self.ensure()
        if self.has_commit(head_sha):
            self._update_ref(f"refs/pr/{number}", head_sha)
            return False
        self.git("fetch", "--quiet", self.url, f"+refs/pull/{number}/head:refs/pr/{number}")
        if not self.has_commit(head_sha):
            raise GitError(
                f"PR {number} head {head_sha} not found after fetch (was the PR updated since "
                "the snapshot? Re-run fetch.)"
            )
        return True

    def ensure_base(self, base_ref: str, base_sha: str) -> str:
        """The commit to diff a PR against: its base commit, fetched with the base
        branch if it's missing (PRs against release branches; the mirror only
        keeps ``master``). Falls back to the fetched branch tip if the base
        commit is gone (force-push)."""
        if not _BRANCH.match(base_ref) or ".." in base_ref:
            raise GitError(f"unexpected base branch name: {base_ref!r}")
        if self.has_commit(base_sha):
            return base_sha
        self.ensure()
        self.git("fetch", "--quiet", self.url, f"+refs/heads/{base_ref}:refs/heads/{base_ref}")
        return base_sha if self.has_commit(base_sha) else f"refs/heads/{base_ref}"

    # -- queries -----------------------------------------------------------

    def has_commit(self, sha: str) -> bool:
        result = subprocess.run(
            ["git", "-C", str(self.path), "cat-file", "-e", f"{sha}^{{commit}}"],
            capture_output=True,
            check=False,
        )
        return result.returncode == 0

    def merge_base(self, a: str, b: str) -> str:
        return self.git("merge-base", a, b).strip()

    def diff(self, base: str, head: str, context_lines: int) -> str:
        return self.git(
            "diff",
            "--no-color",
            "--no-ext-diff",
            f"-U{context_lines}",
            "--find-renames",
            base,
            head,
        )

    def log(self, *args: str) -> str:
        return self.git("log", *args)

    def git(self, *args: str) -> str:
        return _run(["git", "-C", str(self.path), *args])

    # -- worktree ----------------------------------------------------------

    def checkout(self, sha: str, worktree: Path) -> Path:
        """Check out ``sha`` (detached) into the reused review worktree."""
        if (worktree / ".git").exists():
            _run(["git", "-C", str(worktree), "checkout", "--quiet", "--force", "--detach", sha])
            _run(["git", "-C", str(worktree), "clean", "-fdq"])
        else:
            worktree.parent.mkdir(parents=True, exist_ok=True)
            self.git("worktree", "prune")
            self.git("worktree", "add", "--quiet", "--detach", str(worktree), sha)
        return worktree

    # -- internals ---------------------------------------------------------

    def _update_ref(self, ref: str, sha: str) -> None:
        self.git("update-ref", ref, sha)

    def _load_state(self) -> dict:
        if self._state_file.is_file():
            return json.loads(self._state_file.read_text())
        return {}

    def _save_state(self, **values: float) -> None:
        state = self._load_state() | values
        self._state_file.parent.mkdir(parents=True, exist_ok=True)
        self._state_file.write_text(json.dumps(state))


def _run(cmd: list[str]) -> str:
    # Diffs may contain files that aren't UTF-8 (Latin-1 test data, binaries
    # git doesn't detect): never fail on decoding.
    result = subprocess.run(
        cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", check=False
    )
    if result.returncode != 0:
        raise GitError(f"{' '.join(cmd[:4])}...: {result.stderr.strip()}")
    return result.stdout
