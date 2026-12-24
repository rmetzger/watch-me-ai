"""`flink-reviewer post`: the GitHub review request, the preview, and posting."""

import fcntl
import json

import pytest
from typer.testing import CliRunner

from flink_reviewer.cli import app
from flink_reviewer.config import Config
from flink_reviewer.fetch import github
from flink_reviewer.fetch.mirror import Mirror
from flink_reviewer.render.github import preview, review_request
from flink_reviewer.review.schema import Review, ReviewMeta, StoredComment, UnanchoredComment

runner = CliRunner()


def comment(line: int, body: str, severity: str = "blocking") -> dict:
    return {
        "path": "A.java",
        "line": line,
        "side": "RIGHT",
        "severity": severity,
        "category": "correctness",
        "body": body,
        "confidence": 0.9,
    }


def make_review(head: str = "h" * 40, base: str = "b" * 40) -> Review:
    return Review(
        repo="apache/flink",
        pr=5,
        title="[FLINK-1] change",
        base_sha=base,
        head_sha=head,
        verdict="REQUEST_CHANGES",
        risk="medium",
        risk_reason="Changes a field type.",
        summary="Changes `a` to long.",
        comments=[
            StoredComment(**comment(2, "Breaks callers."), excerpt="+    long a;"),
            StoredComment(**comment(9, "Only in the wider diff.", "nit")),
        ],
        unanchored=[UnanchoredComment(**comment(99, "Elsewhere."), reason="line not in diff")],
        meta=ReviewMeta(
            tool_version="0",
            variant_hash="v",
            backend="claude-code",
            model="claude-opus-5-6",
            effort="high",
            skill="eval/skills/custom-flink-review.md",
            created_at="2026-12-24T12:00:00+00:00",
            duration_s=1.0,
        ),
    )


def test_request_is_a_comment_review_with_the_verdict_in_the_body() -> None:
    request = review_request(
        make_review(), {"A.java": {("RIGHT", 2)}}, note="Automated.", project_url="https://x"
    )

    assert request["event"] == "COMMENT"
    assert request["commit_id"] == "h" * 40
    assert request["comments"] == [
        {
            "path": "A.java",
            "line": 2,
            "side": "RIGHT",
            "body": "_blocking · correctness_\n\nBreaks callers.",
        }
    ]
    body = request["body"]
    assert body.startswith("Automated.\n\nRecommendation: changes needed before merge.")
    assert "Risk: medium. Changes a field type." in body
    assert "line 9 (nit · correctness; not in GitHub's diff)\n\nOnly in the wider diff." in body
    assert "line 99 (blocking · correctness; line not in diff)" in body
    assert "skill `custom-flink-review`, [flink-pr-reviewer](https://x)" in body


def test_preview_shows_the_body_and_each_comment_with_its_excerpt() -> None:
    review = make_review()
    request = review_request(review, {"A.java": {("RIGHT", 2)}}, note="", project_url="")

    text = preview(review, request)

    assert "Event: COMMENT. 1 inline comment(s)." in text
    assert "## `A.java` line 2\n\n```diff\n+    long a;\n```" in text
    assert not request["body"].startswith("\n")


def setup_pr(config: Config, upstream, *, with_mirror: bool = True) -> Review:
    repo, base, head = upstream
    if with_mirror:
        mirror = Mirror(config.paths.cache_dir / "flink.git", str(repo), "master", 30)
        mirror.ensure()
        mirror.ensure_pr(5, head)
    review = make_review(head=head, base=base)
    path = config.paths.reviews_dir / "5" / f"{head[:12]}.json"
    path.parent.mkdir(parents=True)
    path.write_text(review.model_dump_json())
    return review


def test_post_without_yes_only_shows_the_review(config: Config, upstream, monkeypatch) -> None:
    setup_pr(config, upstream)
    monkeypatch.setattr(github.GitHubClient, "post", lambda *_a: 1 / 0)

    result = runner.invoke(app, ["post", "5", "--note", "Automated."])

    assert result.exit_code == 0, result.output
    assert "Breaks callers." in result.output and "Nothing posted" in result.output
    assert not list(config.paths.data_dir.glob("prs/5/posted-*"))


def test_post_with_yes_posts_once(config: Config, upstream, monkeypatch) -> None:
    review = setup_pr(config, upstream)
    sent = []

    def fake_post(_self, path, body):
        # A second `post --yes` would wait here instead of posting again.
        lock_file = config.paths.cache_dir / "post.lock"
        with lock_file.open("w") as lock, pytest.raises(BlockingIOError):
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        sent.append((path, body))
        return {"id": 9, "html_url": "https://github.com/apache/flink/pull/5#review-9"}

    monkeypatch.setattr(github, "github_token", lambda: "token")
    monkeypatch.setattr(github.GitHubClient, "post", fake_post)

    result = runner.invoke(app, ["post", "5", "--yes"])

    assert result.exit_code == 0, result.output
    [(path, body)] = sent
    assert path == "/repos/apache/flink/pulls/5/reviews"
    # The upstream fixture's diff is the whole file, so line 9 can't be anchored.
    assert [c["line"] for c in body["comments"]] == [2]
    record = config.paths.data_dir / "prs" / "5" / f"posted-{review.head_sha[:12]}.json"
    assert json.loads(record.read_text())["review_id"] == 9

    again = runner.invoke(app, ["post", "5", "--yes"])
    assert again.exit_code == 1 and "Already posted" in again.output
    assert len(sent) == 1


def test_post_fetches_the_reviewed_commit_into_a_missing_mirror(
    config: Config, upstream, monkeypatch
) -> None:
    """Reviews are committed, the mirror is a local cache: a fresh checkout has
    the review but no mirror."""
    repo, _, _ = upstream
    setup_pr(config, upstream, with_mirror=False)
    home = config.paths.cache_dir.parent
    (home / "config" / "local.toml").write_text(f'[upstream]\ngit_url = "{repo}"\n')

    result = runner.invoke(app, ["post", "5"])

    assert result.exit_code == 0, result.output
    assert "Breaks callers." in result.output
    assert (config.paths.cache_dir / "flink.git" / "HEAD").is_file()
