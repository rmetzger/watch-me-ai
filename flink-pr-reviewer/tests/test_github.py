import json
from pathlib import Path

import httpx

from flink_reviewer.config import load_config
from flink_reviewer.fetch.github import GitHubClient, fetch_pr_snapshot, load_snapshot
from flink_reviewer.fetch.http import HttpClient

PR = {
    "number": 7,
    "title": "[FLINK-123][runtime] Fix thing",
    "body": "Fixes it.",
    "user": {"login": "alice"},
    "state": "open",
    "draft": False,
    "labels": [{"name": "component=Runtime"}],
    "created_at": "2026-11-01T00:00:00Z",
    "updated_at": "2026-11-02T00:00:00Z",
    "base": {"ref": "master", "sha": "b" * 40},
    "head": {"ref": "fix", "sha": "h" * 40},
    "html_url": "https://github.com/apache/flink/pull/7",
}


def commit(i: int) -> dict:
    return {
        "sha": f"{i:040d}",
        "commit": {"message": f"commit {i}", "author": {"date": "2026-11-01T00:00:00Z"}},
        "author": {"login": "alice"},
    }


def handler(request: httpx.Request) -> httpx.Response:
    path = request.url.path
    if path.endswith("/pulls/7"):
        return httpx.Response(200, json=PR)
    if path.endswith("/pulls/7/commits"):
        if request.url.params.get("page") == "2":
            return httpx.Response(200, json=[commit(2)])
        link = '<https://api.github.com/repos/apache/flink/pulls/7/commits?page=2>; rel="next"'
        return httpx.Response(200, json=[commit(1)], headers={"link": link})
    return httpx.Response(200, json=[])


def make_github(tmp_path: Path, transport_handler) -> GitHubClient:
    (tmp_path / "o.toml").write_text(
        '[fair_use.hosts."api.github.com"]\nmin_interval_s = 0\ndaily_request_budget = 100\n'
    )
    config = load_config(tmp_path / "o.toml", include_local=False)
    http = HttpClient(
        config.fair_use, tmp_path / "cache", transport=httpx.MockTransport(transport_handler)
    )
    return GitHubClient(http, token=None)


def test_snapshot_is_written_with_all_pages(tmp_path: Path) -> None:
    github = make_github(tmp_path, handler)

    snapshot, changed = fetch_pr_snapshot(github, "apache/flink", 7, tmp_path / "data")

    assert changed
    assert snapshot["pr"]["author"] == "alice"
    assert snapshot["pr"]["labels"] == ["component=Runtime"]
    assert [c["message"] for c in snapshot["commits"]] == ["commit 1", "commit 2"]
    stored = json.loads((tmp_path / "data/prs/7/pr.json").read_text())
    assert stored == load_snapshot(tmp_path / "data", 7) == snapshot


def test_unchanged_pr_fetches_nothing_else(tmp_path: Path) -> None:
    fetch_pr_snapshot(make_github(tmp_path, handler), "apache/flink", 7, tmp_path / "data")
    seen: list[str] = []

    def counting(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return handler(request)

    _, changed = fetch_pr_snapshot(
        make_github(tmp_path, counting), "apache/flink", 7, tmp_path / "data"
    )

    assert not changed
    assert seen == ["/repos/apache/flink/pulls/7"]
