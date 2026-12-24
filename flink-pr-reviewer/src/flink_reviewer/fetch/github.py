"""PR snapshots from the GitHub API.

Only what git can't provide: title, description, labels, review comments and
discussion. Code and diffs come from the local git mirror. A snapshot is
committed to ``data/prs/<n>/pr.json`` and is the cache of record: if the PR's
``updated_at`` hasn't changed, nothing beyond the (conditional) PR request is
fetched.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from flink_reviewer.fetch.http import HttpClient

API = "https://api.github.com"
_NEXT_LINK = re.compile(r'<([^>]+)>;\s*rel="next"')


def github_token() -> str | None:
    """GITHUB_TOKEN from the environment, else the token `gh` is logged in with."""
    token = os.environ.get("GITHUB_TOKEN")
    if token:
        return token
    if shutil.which("gh"):
        result = subprocess.run(
            ["gh", "auth", "token"], capture_output=True, text=True, check=False
        )
        if result.returncode == 0 and result.stdout.strip():
            return result.stdout.strip()
    return None


class GitHubClient:
    def __init__(self, http: HttpClient, token: str | None) -> None:
        self._http = http
        self._headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        if token:
            self._headers["Authorization"] = f"Bearer {token}"

    def get(self, path: str) -> Any:
        return self._http.get_json(f"{API}{path}", headers=self._headers).body

    def post(self, path: str, body: Any) -> Any:
        return self._http.post_json(f"{API}{path}", body, headers=self._headers).body

    def get_all(self, path: str) -> list[Any]:
        """All pages of a list endpoint (100 items per page)."""
        items: list[Any] = []
        url: str | None = f"{API}{path}"
        params: dict[str, Any] | None = {"per_page": 100}
        while url:
            response = self._http.get_json(url, params=params, headers=self._headers)
            items.extend(response.body)
            match = _NEXT_LINK.search(response.headers.get("link", ""))
            url, params = (match.group(1), None) if match else (None, None)
        return items


def snapshot_path(data_dir: Path, number: int) -> Path:
    return data_dir / "prs" / str(number) / "pr.json"


def load_snapshot(data_dir: Path, number: int) -> dict[str, Any] | None:
    path = snapshot_path(data_dir, number)
    return json.loads(path.read_text()) if path.is_file() else None


def fetch_pr_snapshot(
    github: GitHubClient, repo: str, number: int, data_dir: Path
) -> tuple[dict[str, Any], bool]:
    """Fetch (or reuse) the snapshot of one PR. Returns (snapshot, changed)."""
    pr = github.get(f"/repos/{repo}/pulls/{number}")
    existing = load_snapshot(data_dir, number)
    if existing and existing["pr"]["updated_at"] == pr["updated_at"]:
        return existing, False

    base = f"/repos/{repo}"
    snapshot = {
        "schema_version": 1,
        "repo": repo,
        "fetched_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "pr": _pr_fields(pr),
        "commits": [_commit_fields(c) for c in github.get_all(f"{base}/pulls/{number}/commits")],
        "files": [_file_fields(f) for f in github.get_all(f"{base}/pulls/{number}/files")],
        "reviews": [_review_fields(r) for r in github.get_all(f"{base}/pulls/{number}/reviews")],
        "review_comments": [
            _review_comment_fields(c) for c in github.get_all(f"{base}/pulls/{number}/comments")
        ],
        "issue_comments": [
            _issue_comment_fields(c) for c in github.get_all(f"{base}/issues/{number}/comments")
        ],
    }
    path = snapshot_path(data_dir, number)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(snapshot, indent=2, ensure_ascii=False) + "\n")
    return snapshot, True


def _login(user: dict[str, Any] | None) -> str | None:
    return user.get("login") if user else None


def _pr_fields(pr: dict[str, Any]) -> dict[str, Any]:
    return {
        "number": pr["number"],
        "title": pr["title"],
        "body": pr.get("body") or "",
        "author": _login(pr.get("user")),
        "state": pr["state"],
        "draft": pr.get("draft", False),
        "merged": pr.get("merged", False),
        "labels": [label["name"] for label in pr.get("labels", [])],
        "created_at": pr["created_at"],
        "updated_at": pr["updated_at"],
        "closed_at": pr.get("closed_at"),
        "merged_at": pr.get("merged_at"),
        "base_ref": pr["base"]["ref"],
        "base_sha": pr["base"]["sha"],
        "head_ref": pr["head"]["ref"],
        "head_sha": pr["head"]["sha"],
        "additions": pr.get("additions"),
        "deletions": pr.get("deletions"),
        "changed_files": pr.get("changed_files"),
        "html_url": pr["html_url"],
    }


def _commit_fields(commit: dict[str, Any]) -> dict[str, Any]:
    return {
        "sha": commit["sha"],
        "message": commit["commit"]["message"],
        "author": _login(commit.get("author")),
        "date": commit["commit"]["author"]["date"],
    }


def _file_fields(file: dict[str, Any]) -> dict[str, Any]:
    return {
        "filename": file["filename"],
        "status": file["status"],
        "additions": file["additions"],
        "deletions": file["deletions"],
        "previous_filename": file.get("previous_filename"),
    }


def _review_fields(review: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": review["id"],
        "author": _login(review.get("user")),
        "state": review["state"],
        "body": review.get("body") or "",
        "commit_id": review.get("commit_id"),
        "submitted_at": review.get("submitted_at"),
    }


def _review_comment_fields(comment: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": comment["id"],
        "review_id": comment.get("pull_request_review_id"),
        "in_reply_to_id": comment.get("in_reply_to_id"),
        "author": _login(comment.get("user")),
        "path": comment["path"],
        "line": comment.get("line"),
        "original_line": comment.get("original_line"),
        "side": comment.get("side"),
        "commit_id": comment.get("commit_id"),
        "original_commit_id": comment.get("original_commit_id"),
        "body": comment["body"],
        "created_at": comment["created_at"],
    }


def _issue_comment_fields(comment: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": comment["id"],
        "author": _login(comment.get("user")),
        "body": comment["body"],
        "created_at": comment["created_at"],
    }
