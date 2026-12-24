import threading
from datetime import UTC, datetime, timedelta

import pytest

from flink_reviewer.backends import AgentResult, AgentTask, BackendError, UsageLimitError
from flink_reviewer.budget import BudgetStatus
from flink_reviewer.config import Config
from flink_reviewer.fetch.http import HttpError, RateLimitedError
from flink_reviewer.fetch.mirror import Mirror
from flink_reviewer.service.queue import Job, Queue
from flink_reviewer.service.worker import (
    HEARTBEAT_KEY,
    STATE_KEY,
    Outcome,
    Worker,
    run_job,
    worker_status,
)

NOW = datetime(2026, 11, 24, 12, tzinfo=UTC)
OK = BudgetStatus(today=0, month=0, max_per_day=10, max_per_month=200)
SPENT = BudgetStatus(today=10, month=10, max_per_day=10, max_per_month=200)


@pytest.fixture
def queue(tmp_path) -> Queue:
    return Queue(tmp_path / "queue.sqlite3", clock=lambda: NOW)


def make_worker(queue: Queue, process, budget=OK, clock=lambda: NOW) -> Worker:
    return Worker(
        queue,
        process,
        lambda: budget,
        max_attempts=3,
        poll_interval_s=0,
        retry_after=timedelta(minutes=30),
        clock=clock,
    )


def test_step_processes_one_job(queue: Queue) -> None:
    seen: list[Job] = []

    def process(job: Job) -> Outcome:
        seen.append(job)
        return Outcome("done", "Comments, 2 comments", head_sha="h" * 40, title="T")

    worker = make_worker(queue, process)
    assert not worker.step()
    assert queue.get_meta(STATE_KEY) == "idle"

    job, _ = queue.submit("apache/flink", 5, "x")
    assert worker.step()

    finished = queue.get(job.id)
    assert [j.id for j in seen] == [job.id] and seen[0].status == "running"
    assert (finished.status, finished.message, finished.head_sha) == (
        "done",
        "Comments, 2 comments",
        "h" * 40,
    )


def test_step_records_crashes_as_failures(queue: Queue) -> None:
    def process(job: Job) -> Outcome:
        raise ValueError("boom")

    job, _ = queue.submit("apache/flink", 5, "x")
    make_worker(queue, process).step()

    failed = queue.get(job.id)
    assert failed.status == "failed" and failed.message == "Unexpected error in the worker."
    assert "ValueError: boom" in failed.detail


def test_step_pauses_when_budget_is_spent(queue: Queue) -> None:
    job, _ = queue.submit("apache/flink", 5, "x")

    assert not make_worker(queue, lambda j: pytest.fail("must not run"), SPENT).step()
    assert queue.get(job.id).status == "queued"
    assert queue.get_meta(STATE_KEY) == "paused, daily limit of 10 reviews reached"


def test_retry_requeues_at_the_front_and_pauses(queue: Queue) -> None:
    now = [NOW]
    calls: list[int] = []

    def process(job: Job) -> Outcome:
        calls.append(job.id)
        if len(calls) == 1:
            return Outcome("retry", "Waiting: model usage limit reached.", detail="429")
        return Outcome("done", "Comments, 1 comment")

    first, _ = queue.submit("apache/flink", 1, "x")
    queue.submit("apache/flink", 2, "x")
    worker = make_worker(queue, process, clock=lambda: now[0])

    assert worker.step()
    waiting = queue.get(first.id)
    assert waiting.status == "queued" and waiting.attempts == 0
    assert waiting.message == "Waiting: model usage limit reached."
    assert queue.get_meta(STATE_KEY) == "paused until 12:30 UTC (model usage limit reached)"

    now[0] += timedelta(minutes=29)
    assert not worker.step() and calls == [first.id]

    now[0] += timedelta(minutes=2)
    assert worker.step() and calls == [first.id, first.id]  # same job, first in line
    assert queue.get(first.id).status == "done"


def test_pause_survives_a_restart(queue: Queue) -> None:
    now = [NOW]
    job, _ = queue.submit("apache/flink", 1, "x")
    limited = Outcome("retry", "Waiting: model usage limit reached.")
    make_worker(queue, lambda j: limited, clock=lambda: now[0]).step()
    queue.set_meta(STATE_KEY, "stopped")

    restarted = make_worker(queue, lambda j: Outcome("done", "ok"), clock=lambda: now[0])
    now[0] += timedelta(minutes=29)
    assert not restarted.step() and queue.get(job.id).status == "queued"
    assert queue.get_meta(STATE_KEY) == "paused until 12:30 UTC (model usage limit reached)"

    now[0] += timedelta(minutes=1)
    assert restarted.step() and queue.get(job.id).status == "done"


@pytest.mark.parametrize(("retry_in_min", "paused_min"), [(60, 60), (5, 30)])
def test_pause_lasts_at_least_until_retry_at(
    queue: Queue, retry_in_min: int, paused_min: int
) -> None:
    now = [NOW]
    calls: list[int] = []

    def process(job: Job) -> Outcome:
        calls.append(job.id)
        return Outcome("retry", "Waiting: x.", retry_at=NOW + timedelta(minutes=retry_in_min))

    queue.submit("apache/flink", 1, "x")
    worker = make_worker(queue, process, clock=lambda: now[0])
    worker.step()

    now[0] = NOW + timedelta(minutes=paused_min, seconds=-1)
    assert not worker.step() and len(calls) == 1
    now[0] = NOW + timedelta(minutes=paused_min)
    assert worker.step() and len(calls) == 2


def test_run_recovers_beats_and_stops(queue: Queue) -> None:
    interrupted, _ = queue.submit("apache/flink", 5, "x")
    queue.claim_next()  # left "running" by a killed worker
    stop = threading.Event()

    def process(job: Job) -> Outcome:
        stop.set()
        return Outcome("skipped", "already reviewed")

    make_worker(queue, process).run(stop)

    assert queue.get(interrupted.id).status == "skipped"
    assert queue.get(interrupted.id).attempts == 2
    assert queue.get_meta(HEARTBEAT_KEY) == NOW.isoformat(timespec="seconds")
    assert queue.get_meta(STATE_KEY) == "stopped"


def test_worker_status(queue: Queue) -> None:
    assert worker_status(queue, NOW) == "not running"
    queue.set_meta(HEARTBEAT_KEY, NOW.isoformat())
    queue.set_meta(STATE_KEY, "reviewing #5")
    assert worker_status(queue, NOW + timedelta(seconds=60)) == "reviewing #5"
    assert worker_status(queue, NOW + timedelta(minutes=5)) == (
        "not running (last seen 2026-11-24 12:00 UTC)"
    )


# -- run_job end to end: local git "upstream", fake GitHub, fake model ------


class FakeGitHub:
    def __init__(self, base: str, head: str) -> None:
        self.pr = {
            "number": 5,
            "title": "[FLINK-1] change",
            "body": "",
            "user": {"login": "alice"},
            "state": "open",
            "draft": False,
            "labels": [],
            "created_at": "2026-11-01T00:00:00Z",
            "updated_at": "2026-11-02T00:00:00Z",
            "base": {"ref": "master", "sha": base},
            "head": {"ref": "pr", "sha": head},
            "html_url": "https://github.com/apache/flink/pull/5",
        }
        self.commits = [
            {
                "sha": head,
                "commit": {"message": "[FLINK-1] change", "author": {"date": "2026-11-01"}},
                "author": {"login": "alice"},
            }
        ]

    def get(self, path: str):
        if path == "/repos/apache/flink/pulls/5":
            return self.pr
        raise HttpError(f"404 for {path}: Not Found", 404)

    def get_all(self, path: str):
        return self.commits if path.endswith("/commits") else []


class FakeBackend:
    name = "fake"

    def __init__(self, error: Exception | None = None) -> None:
        self.error = error

    def run(self, task: AgentTask) -> AgentResult:
        if self.error:
            raise self.error
        output = {
            "summary": "Fine.",
            "verdict": "COMMENT",
            "risk": "low",
            "risk_reason": "One field.",
            "comments": [
                {
                    "path": "A.java",
                    "line": 2,
                    "side": "RIGHT",
                    "severity": "nit",
                    "category": "style",
                    "body": "Nit.",
                    "confidence": 0.6,
                }
            ],
        }
        return AgentResult(output=output, model="fake-model", duration_s=1.0)


def job_for(queue: Queue, pr: int) -> Job:
    queue.submit("apache/flink", pr, "x")
    return queue.claim_next()


def test_run_job_reviews_then_skips(config: Config, upstream, queue: Queue) -> None:
    repo, base, head = upstream
    mirror = Mirror(config.paths.cache_dir / "flink.git", str(repo), "master", 30)
    github = FakeGitHub(base, head)

    job = job_for(queue, 5)
    outcome = run_job(config, job, github, mirror, FakeBackend(), queue.describe)

    described = queue.get(job.id)
    assert (described.title, described.head_sha) == ("[FLINK-1] change", head)
    assert outcome == Outcome(
        "done", "Comments, 1 comment", head_sha=head, title="[FLINK-1] change"
    )
    review = config.paths.reviews_dir / "5" / f"{head[:12]}.json"
    assert review.is_file() and review.with_suffix(".md").is_file()
    assert (config.paths.data_dir / "prs" / "5" / "pr.json").is_file()

    again = run_job(config, job_for(queue, 5), github, mirror, FakeBackend())
    assert again.status == "skipped" and "already reviewed" in again.message


def test_run_job_failures(config: Config, upstream, queue: Queue) -> None:
    repo, base, head = upstream
    mirror = Mirror(config.paths.cache_dir / "flink.git", str(repo), "master", 30)
    github = FakeGitHub(base, head)

    missing = run_job(config, job_for(queue, 6), github, mirror, FakeBackend())
    assert missing.status == "failed" and missing.message == "apache/flink#6 doesn't exist."

    broken = run_job(
        config, job_for(queue, 5), github, mirror, FakeBackend(BackendError("secret detail"))
    )
    assert broken.status == "failed" and broken.message == "The review run failed."
    assert broken.detail == "secret detail" and broken.head_sha == head


def test_run_job_retries_on_usage_limits(config: Config, upstream, queue: Queue) -> None:
    repo, base, head = upstream
    mirror = Mirror(config.paths.cache_dir / "flink.git", str(repo), "master", 30)
    backend = FakeBackend(UsageLimitError("API Error: 429"))

    outcome = run_job(config, job_for(queue, 5), FakeGitHub(base, head), mirror, backend)

    assert outcome.status == "retry" and outcome.head_sha == head


def test_run_job_passes_on_github_retry_time(config: Config, upstream, queue: Queue) -> None:
    repo, base, head = upstream
    mirror = Mirror(config.paths.cache_dir / "flink.git", str(repo), "master", 30)
    github = FakeGitHub(base, head)
    retry_at = NOW + timedelta(hours=1)

    def limited(path: str):
        raise RateLimitedError("limited", retry_at)

    github.get = limited
    outcome = run_job(config, job_for(queue, 5), github, mirror, FakeBackend())

    assert (outcome.status, outcome.retry_at) == ("retry", retry_at)
