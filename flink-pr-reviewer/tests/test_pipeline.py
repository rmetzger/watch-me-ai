"""End-to-end pipeline against a local git "upstream" and a fake backend."""

import json
from dataclasses import replace

import pytest
from conftest import git

from flink_reviewer.backends import AgentResult, AgentTask, BackendError, UsageLimitError
from flink_reviewer.config import Config
from flink_reviewer.fetch.context import ContextDocument, PrContext, context_path
from flink_reviewer.fetch.mirror import Mirror
from flink_reviewer.render.markdown import render
from flink_reviewer.review.pipeline import ReviewSkippedError, review_pr, skill_hash, variant_hash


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
                "risk": "medium",
                "risk_reason": "Changes a field type.",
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


def test_review_end_to_end(config: Config, upstream) -> None:
    repo, base, head = upstream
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
    assert (review.risk, review.meta.skill) == ("medium", "")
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
    assert "**Risk:** medium. Changes a field type." in md

    with pytest.raises(ReviewSkippedError, match="already reviewed"):
        review_pr(config, snapshot, mirror, backend)


def test_release_branch_pr_is_diffed_against_its_own_base(config: Config, upstream) -> None:
    """The mirror only keeps master. A backport's base commit must be fetched with
    its branch; diffing against master would add the whole release branch."""
    repo, base, _ = upstream
    git(repo, "checkout", "-qb", "release-1", base)
    (repo / "Release.java").write_text("class Release {}\n")
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "release-only work")
    git(repo, "checkout", "-qb", "backport")
    (repo / "B.txt").write_bytes("caf\xe9\n".encode("latin-1"))  # not UTF-8
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "[BP-1][FLINK-2] backport")
    head = git(repo, "rev-parse", "HEAD")
    git(repo, "update-ref", "refs/pull/6/head", head)
    git(repo, "checkout", "-q", "release-1")
    (repo / "Later.java").write_text("class Later {}\n")  # the branch moved on
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "later release work")
    release_tip = git(repo, "rev-parse", "HEAD")
    git(repo, "checkout", "-q", "master")

    # file:// makes git transfer only reachable objects, like a network clone
    # (a plain local clone would copy the release branch's objects too).
    mirror = Mirror(config.paths.cache_dir / "flink.git", f"file://{repo}", "master", 30)
    mirror.ensure()
    assert not mirror.has_commit(release_tip)
    snapshot = {
        "repo": "apache/flink",
        "pr": {
            "number": 6,
            "title": "[BP-1][FLINK-2] backport",
            "body": "",
            "author": "alice",
            "labels": [],
            "base_ref": "release-1",
            "base_sha": release_tip,
            "head_sha": head,
        },
        "commits": [{"sha": head, "message": "[BP-1][FLINK-2] backport"}],
    }
    backend = FakeBackend()

    review_pr(config, snapshot, mirror, backend)

    prompt = backend.tasks[0].prompt
    assert "B.txt" in prompt and "caf\ufffd" in prompt
    assert "Release.java" not in prompt and "Later.java" not in prompt
    assert mirror.has_commit(release_tip)


def test_skill_is_inserted_into_the_skill_prompt(config: Config, upstream) -> None:
    repo, base, head = upstream
    home = config.paths.prompts_dir.parent
    (config.paths.prompts_dir / "default" / "skill.md").write_text("before\n{{SKILL}}\nafter")
    (home / "skills").mkdir()
    (home / "skills" / "flink.md").write_text("Check checkpoints.\n")
    plain_hash = variant_hash(config, config.paths.prompts_dir / "default")
    config = config.model_copy(
        update={"review": config.review.model_copy(update={"skill": "skills/flink.md"})}
    )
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

    review, _ = review_pr(config, snapshot, mirror, backend)

    assert backend.tasks[0].system_prompt == "before\nCheck checkpoints.\nafter"
    assert review.meta.skill == "skills/flink.md"
    assert review.meta.skill_hash == skill_hash(home / "skills" / "flink.md")
    assert review.meta.variant_hash != plain_hash


class FakeAgents(FakeBackend):
    """Specialists raise one concern each; the judge returns the review above."""

    def __init__(self) -> None:
        super().__init__()
        self.failures: list[Exception] = []  # raised by the next judge calls

    def run(self, task: AgentTask) -> AgentResult:
        if "decisions" in task.schema["properties"]:
            if self.failures:
                self.tasks.append(task)
                raise self.failures.pop(0)
            result = super().run(task)
            output = {**result.output, "decisions": []}
        else:
            result = super().run(task)
            name = "runtime" if "FOCUS-RUNTIME" in task.system_prompt else "contracts"
            concern = {"title": f"concern from {name}"}
            output = {"coverage": [], "concerns": [concern], "dismissed": []}
        return replace(result, output=output, model=task.model)


def test_skill_directory_runs_specialists_and_judge(config: Config, upstream) -> None:
    repo, base, head = upstream
    prompts = config.paths.prompts_dir / "default"
    (prompts / "skill.md").write_text("judge env\n{{SKILL}}")
    (prompts / "specialist.md").write_text("specialist env\n{{SKILL}}")
    skill = config.paths.prompts_dir.parent / "skills" / "multi"
    (skill / "specialists").mkdir(parents=True)
    (skill / "shared.md").write_text("SHARED")
    (skill / "judge.md").write_text("JUDGE")
    (skill / "specialists" / "contracts.md").write_text("FOCUS-CONTRACTS")
    (skill / "specialists" / "runtime.md").write_text("FOCUS-RUNTIME")
    review_config = config.review.model_copy(update={"skill": "skills/multi"})
    models = config.models.model_copy(update={"review": "m-spec", "verify": "m-judge"})
    config = config.model_copy(update={"review": review_config, "models": models})
    mirror = Mirror(config.paths.cache_dir / "flink.git", str(repo), "master", 30)
    mirror.ensure()
    snapshot = {
        "repo": "apache/flink",
        "pr": {
            "number": 5,
            "title": "[FLINK-1] change",
            "body": "PR-TEXT",
            "author": "alice",
            "labels": [],
            "base_ref": "master",
            "base_sha": base,
            "head_sha": head,
        },
        "commits": [{"sha": head, "message": "[FLINK-1] change"}],
    }
    backend = FakeAgents()
    backend.failures = [UsageLimitError("limit")]

    with pytest.raises(UsageLimitError):
        review_pr(config, snapshot, mirror, backend)
    assert len(backend.tasks) == 3

    # The next attempt reuses the specialists' reports; one bad answer is retried.
    backend.failures = [BackendError("no structured output")]
    review, _ = review_pr(config, snapshot, mirror, backend)
    assert len(backend.tasks) == 5
    judge = backend.tasks[-1]
    assert judge.model == "m-judge" and judge.system_prompt == "judge env\nJUDGE"
    assert "concern from contracts" in judge.prompt and "concern from runtime" in judge.prompt
    specialists = backend.tasks[:2]
    assert {t.model for t in specialists} == {"m-spec"}
    assert all(t.system_prompt.startswith("specialist env\nSHARED") for t in specialists)
    # The PR's text is untrusted and must stay out of the system prompt.
    assert all("PR-TEXT" in t.prompt and "PR-TEXT" not in t.system_prompt for t in backend.tasks)

    assert [c.line for c in review.comments] == [2]
    assert review.meta.model == "m-spec,m-judge"
    assert review.meta.skill_hash == skill_hash(skill)
    assert review.meta.cost_usd_estimate == pytest.approx(0.3)
    assert review.meta.usage["total"] == {"input_tokens": 15, "output_tokens": 18}

    review_pr(config, snapshot, mirror, backend, force=True)
    assert len(backend.tasks) == 8  # a finished review leaves nothing to reuse

    # With a ticket, one more specialist compares the PR with it.
    (prompts / "intent.md").write_text("INTENT")
    (prompts / "context.md").write_text("USE-TICKET")
    document = ContextDocument(kind="jira", name="FLINK-1", url="https://jira/1", text="TICKET")
    path = context_path(config.paths.data_dir, 5)
    path.parent.mkdir(parents=True)
    path.write_text(PrContext(documents=[document], missing=["FLIP-2"]).model_dump_json())
    review, _ = review_pr(config, snapshot, mirror, backend, force=True)
    *specialists, judge = backend.tasks[8:]
    assert sum(t.system_prompt == "specialist env\nINTENT" for t in specialists) == 1
    assert len(specialists) == 3 and all("TICKET" in t.prompt for t in specialists)
    assert "USE-TICKET" in judge.system_prompt and "Specialist `intent`" in judge.prompt
    assert [c.name for c in review.meta.context] == ["FLINK-1"]
    assert review.meta.context_missing == ["FLIP-2"]
