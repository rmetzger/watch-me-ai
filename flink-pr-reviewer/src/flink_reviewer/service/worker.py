"""The review worker: takes one job at a time from the queue and reviews it.

Runs as `flink-reviewer worker`. For each job: update the Flink mirror (at
most every 30 minutes), fetch the PR snapshot (GitHub API, cached), review the
PR's current head commit, and store ``reviews/<pr>/<sha>.json`` and ``.md``
plus a ledger entry, exactly like `flink-reviewer fetch` and `review`.

When the daily or monthly review budget is used up, the worker pauses and
waiting jobs start once the limit resets. When the model's usage limit or
GitHub's rate limit is hit, the job goes back to the front of the queue and
the worker pauses for ``worker.retry_after_min``, or longer if GitHub asks for
it. The pause is stored in the queue database, so it survives a restart. A
heartbeat there tells the website whether the worker is running.
"""

from __future__ import annotations

import json
import logging
import signal
import threading
import traceback
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal

from flink_reviewer.budget import BudgetStatus

if TYPE_CHECKING:
    from flink_reviewer.backends import Backend
    from flink_reviewer.config import Config
    from flink_reviewer.fetch.github import GitHubClient
    from flink_reviewer.fetch.mirror import Mirror
    from flink_reviewer.service.queue import Job, Queue

log = logging.getLogger(__name__)

HEARTBEAT_KEY = "worker_heartbeat"
STATE_KEY = "worker_state"
PAUSE_KEY = "worker_pause"  # JSON: until, reason
HEARTBEAT_S = 30
OFFLINE_AFTER_S = 120

_VERDICT_TEXT = {
    "APPROVE": "Ready to merge",
    "COMMENT": "Comments",
    "REQUEST_CHANGES": "Changes needed",
}


@dataclass(frozen=True)
class Outcome:
    # "retry": a temporary limit; the job is queued again and the worker pauses.
    status: Literal["done", "skipped", "failed", "retry"]
    message: str  # shown on the website
    detail: str | None = None  # private: logs and `flink-reviewer queue`
    head_sha: str | None = None
    title: str | None = None
    retry_at: datetime | None = None  # with "retry": not before this time


Process = Callable[["Job"], Outcome]


def run_job(
    config: Config,
    job: Job,
    github: GitHubClient,
    mirror: Mirror,
    backend: Backend,
    describe: Callable[[int, str, str], None] = lambda job_id, title, head_sha: None,
    fetch_context: Callable[[dict[str, Any]], object] = lambda snapshot: None,
) -> Outcome:
    """Fetch and review one PR. Expected failures become an Outcome. ``describe``
    is called with the PR's title and head commit before the review starts, then
    ``fetch_context`` with the snapshot, to load the Jira ticket and FLIP."""
    from flink_reviewer.backends import BackendError, UsageLimitError
    from flink_reviewer.fetch.github import fetch_pr_snapshot
    from flink_reviewer.fetch.http import BudgetExceededError, HttpError, RateLimitedError
    from flink_reviewer.fetch.mirror import GitError
    from flink_reviewer.render.markdown import render
    from flink_reviewer.review.pipeline import ReviewSkippedError, review_pr

    try:
        mirror.sync_base()
        snapshot, _ = fetch_pr_snapshot(github, job.repo, job.pr, config.paths.data_dir)
    except HttpError as e:
        if e.status == 404:
            return Outcome("failed", f"{job.repo}#{job.pr} doesn't exist.", detail=str(e))
        return Outcome("failed", f"GitHub request failed (HTTP {e.status}).", detail=str(e))
    except RateLimitedError as e:
        return Outcome(
            "retry",
            "Waiting: GitHub request limit reached.",
            detail=str(e),
            retry_at=e.retry_at,
        )
    except BudgetExceededError as e:
        return Outcome("retry", "Waiting: GitHub request limit reached.", detail=str(e))
    except GitError as e:
        return Outcome("failed", "Updating the Flink git mirror failed.", detail=str(e))

    pr = snapshot["pr"]
    found = {"head_sha": pr["head_sha"], "title": pr["title"]}
    describe(job.id, pr["title"], pr["head_sha"])
    fetch_context(snapshot)
    try:
        review, path = review_pr(
            config, snapshot, mirror, backend, force=job.force, allow_large=job.allow_large
        )
    except ReviewSkippedError as e:
        return Outcome("skipped", str(e), **found)
    except UsageLimitError as e:
        return Outcome("retry", "Waiting: model usage limit reached.", detail=str(e), **found)
    except BackendError as e:
        return Outcome("failed", "The review run failed.", detail=str(e), **found)
    except GitError as e:
        return Outcome("failed", "A git operation failed.", detail=str(e), **found)
    path.with_suffix(".md").write_text(render(review))
    comments = len(review.comments) + len(review.unanchored)
    return Outcome(
        "done",
        f"{_VERDICT_TEXT[review.verdict]}, {comments} comment{'s' if comments != 1 else ''}",
        **found,
    )


def make_process(config: Config) -> Process:
    """The real job processor: GitHub API, git mirror, configured model backend."""
    from flink_reviewer.backends import make_backend
    from flink_reviewer.fetch.context import refresh_context
    from flink_reviewer.fetch.github import GitHubClient, github_token
    from flink_reviewer.fetch.http import HttpClient
    from flink_reviewer.fetch.mirror import Mirror
    from flink_reviewer.service.queue import open_queue

    describe = open_queue(config).describe
    mirror = Mirror.from_config(config)
    backend = make_backend(config)

    def process(job: Job) -> Outcome:
        http = HttpClient(config.fair_use, config.paths.cache_dir)
        try:
            return run_job(
                config,
                job,
                GitHubClient(http, github_token()),
                mirror,
                backend,
                describe,
                lambda snapshot: refresh_context(config, http, snapshot),
            )
        finally:
            http.close()

    return process


def _now() -> datetime:
    return datetime.now(UTC)


class Worker:
    def __init__(
        self,
        queue: Queue,
        process: Process,
        budget: Callable[[], BudgetStatus],
        *,
        max_attempts: int,
        poll_interval_s: float,
        retry_after: timedelta = timedelta(minutes=30),
        clock: Callable[[], datetime] = _now,
    ) -> None:
        self._queue = queue
        self._process = process
        self._budget = budget
        self._max_attempts = max_attempts
        self._poll_interval_s = poll_interval_s
        self._retry_after = retry_after
        self._clock = clock

    def step(self) -> bool:
        """Run at most one job. Returns True if a job ran."""
        if self._limit_pause():
            return False
        paused = self._budget().exhausted
        if paused:
            self._set_state(f"paused, {paused}")
            return False
        job = self._queue.claim_next()
        if job is None:
            self._set_state("idle")
            return False
        self._set_state(f"reviewing #{job.pr}")
        log.info("job %s: reviewing %s#%s (attempt %s)", job.id, job.repo, job.pr, job.attempts)
        try:
            outcome = self._process(job)
        except Exception:
            outcome = Outcome(
                "failed", "Unexpected error in the worker.", detail=traceback.format_exc()
            )
        if outcome.status == "retry":
            until = self._clock() + self._retry_after
            if outcome.retry_at:
                until = max(until, outcome.retry_at)
            reason = outcome.message.removeprefix("Waiting: ").rstrip(".")
            pause = json.dumps({"until": until.isoformat(), "reason": reason})
            self._queue.requeue(job.id, outcome.message, {PAUSE_KEY: pause})
            log.warning("job %s: #%s back in the queue: %s", job.id, job.pr, outcome.detail)
            self._limit_pause()
            return True
        self._queue.finish(
            job.id,
            outcome.status,
            outcome.message,
            detail=outcome.detail,
            head_sha=outcome.head_sha,
            title=outcome.title,
        )
        log.info("job %s: #%s %s: %s", job.id, job.pr, outcome.status, outcome.message)
        if outcome.detail:
            log.warning("job %s: details: %s", job.id, outcome.detail)
        self._set_state("idle")
        return True

    def _limit_pause(self) -> bool:
        """Whether a usage or rate limit pause is running; if so, show it."""
        stored = self._queue.get_meta(PAUSE_KEY)
        if not stored:
            return False
        pause = json.loads(stored)
        until = datetime.fromisoformat(pause["until"])
        if self._clock() >= until:
            return False
        self._set_state(f"paused until {until.astimezone(UTC):%H:%M} UTC ({pause['reason']})")
        return True

    def run(self, stop: threading.Event) -> None:
        touched = self._queue.recover(self._max_attempts)
        if touched:
            log.info("recovered %s interrupted job(s)", touched)
        self._beat()
        heartbeat = threading.Thread(target=self._heartbeat_loop, args=(stop,), daemon=True)
        heartbeat.start()
        while not stop.is_set():
            if not self.step():
                stop.wait(self._poll_interval_s)
        self._set_state("stopped")

    def _heartbeat_loop(self, stop: threading.Event) -> None:
        while not stop.wait(HEARTBEAT_S):
            try:
                self._beat()
            except Exception:  # the database may be busy; try again next time
                log.exception("heartbeat failed")

    def _beat(self) -> None:
        self._queue.set_meta(HEARTBEAT_KEY, self._clock().isoformat(timespec="seconds"))

    def _set_state(self, state: str) -> None:
        if self._queue.get_meta(STATE_KEY) != state:
            self._queue.set_meta(STATE_KEY, state)


def worker_status(queue: Queue, now: datetime) -> str:
    """What the website shows about the worker."""
    beat = queue.get_meta(HEARTBEAT_KEY)
    if not beat:
        return "not running"
    seen = datetime.fromisoformat(beat)
    if (now - seen).total_seconds() > OFFLINE_AFTER_S:
        return f"not running (last seen {seen.astimezone(UTC):%Y-%m-%d %H:%M} UTC)"
    return queue.get_meta(STATE_KEY) or "idle"


def run_worker(config: Config) -> None:
    from flink_reviewer.budget import review_budget
    from flink_reviewer.service.queue import open_queue

    stop = threading.Event()

    def on_signal(signum: int, _frame: object) -> None:
        log.info("signal %s: stopping after the current job", signum)
        stop.set()

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    ledger = config.paths.runs_dir / "ledger.jsonl"
    worker = Worker(
        open_queue(config),
        make_process(config),
        lambda: review_budget(ledger, config.budget, _now()),
        max_attempts=config.worker.max_attempts,
        poll_interval_s=config.worker.poll_interval_s,
        retry_after=timedelta(minutes=config.worker.retry_after_min),
    )
    log.info("worker started; queue %s", config.paths.state_dir)
    worker.run(stop)
    log.info("worker stopped")
