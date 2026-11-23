"""End-to-end pipeline against a local git "upstream" and a fake backend."""

import json
import subprocess
from pathlib import Path

import pytest

from flink_reviewer.backends import AgentResult, AgentTask
from flink_reviewer.config import load_config
from flink_reviewer.fetch.mirror import Mirror
from flink_reviewer.render.markdown import render
from flink_reviewer.review.pipeline import ReviewSkippedError, review_pr


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@t", "-C", str(cwd), *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


@pytest.fixture
def upstream(tmp_path: Path) -> tuple[Path, str, str]:
    repo = tmp_path / "upstream"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "master")
    (repo / "A.java").write_text("class A {\n    int a;\n}\n")
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "base")
    base = git(repo, "rev-parse", "HEAD")
    git(repo, "checkout", "-qb", "pr")
    (repo / "A.java").write_text("class A {\n    long a;\n    long b;\n}\n")
    git(repo, "commit", "-qam", "[FLINK-1] change")
    head = git(repo, "rev-parse", "HEAD")
    git(repo, "update-ref", "refs/pull/5/head", head)
    git(repo, "checkout", "-q", "master")
    return repo, base, head


class FakeBackend:
    name = "fake"

    def __init__(self) -> None:
        self.tasks: list[AgentTask] = []

    def run(self, task: AgentTask) -> AgentResult:
        self.tasks.append(task)
        return AgentResult(
            output={
                "summary": "Changes `a` to long.",
                "verdict": "REQUEST_CHANGES",
                "comments": [
                    {
                        "path": "A.java",
                        "line": 2,
                        "side": "RIGHT",
                        "severity": "blocking",
                        "category": "api-compatibility",
                        "body": "Breaks callers.",
                        "confidence": 0.9,
                    },
                    {
                        "path": "A.java",
                        "line": 99,
                        "side": "RIGHT",
                        "severity": "nit",
                        "category": "style",
                        "body": "Somewhere else.",
                        "confidence": 0.5,
                    },
                ],
            },
            model="fake-model",
            duration_s=1.5,
            num_turns=3,
            cost_usd_estimate=0.1,
            usage={"total": {"input_tokens": 5, "output_tokens": 6}},
        )


def test_review_end_to_end(tmp_path: Path, upstream, monkeypatch: pytest.MonkeyPatch) -> None:
    repo, base, head = upstream
    monkeypatch.setenv("FLINK_REVIEWER_HOME", str(tmp_path / "home"))
    home = tmp_path / "home"
    (home / "config").mkdir(parents=True)
    root = Path(__file__).resolve().parents[1]
    (home / "config" / "default.toml").write_text((root / "config/default.toml").read_text())
    (home / "prompts" / "default").mkdir(parents=True)
    (home / "prompts" / "default" / "system.md").write_text("system prompt")
    config = load_config(include_local=False)

    mirror = Mirror(config.paths.cache_dir / "flink.git", str(repo), "master", 30)
    mirror.ensure()
    snapshot = {
        "repo": "apache/flink",
        "pr": {
            "number": 5,
            "title": "[FLINK-1] change",
            "body": "",
            "author": "alice",
            "labels": [],
            "base_ref": "master",
            "base_sha": base,
            "head_sha": head,
        },
        "commits": [{"sha": head, "message": "[FLINK-1] change"}],
    }
    backend = FakeBackend()

    review, path = review_pr(config, snapshot, mirror, backend)

    task = backend.tasks[0]
    assert "R2      +     long a;" in task.prompt
    assert "JIRA: FLINK-1" in task.prompt
    assert task.system_prompt == "system prompt"
    assert (task.workdir / "A.java").read_text().startswith("class A {\n    long a;")
    assert review.verdict == "REQUEST_CHANGES"
    assert [c.line for c in review.comments] == [2]
    assert "+    long a;" in review.comments[0].excerpt
    assert [(c.line, c.reason) for c in review.unanchored] == [(99, "line not in diff")]
    assert path == config.paths.reviews_dir / "5" / f"{head[:12]}.json"
    ledger = [
        json.loads(x) for x in (config.paths.runs_dir / "ledger.jsonl").read_text().splitlines()
    ]
    assert ledger[0]["pr"] == 5 and ledger[0]["cost_usd_estimate"] == 0.1

    md = render(review)
    assert "Changes needed before merge" in md and "Breaks callers." in md

    with pytest.raises(ReviewSkippedError, match="already reviewed"):
        review_pr(config, snapshot, mirror, backend)
