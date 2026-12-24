from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from flink_reviewer.service.queue import Queue, QueueFullError


class Clock:
    def __init__(self) -> None:
        self.now = datetime(2026, 11, 24, 12, tzinfo=UTC)

    def __call__(self) -> datetime:
        self.now += timedelta(seconds=1)
        return self.now


@pytest.fixture
def queue(tmp_path: Path) -> Queue:
    return Queue(tmp_path / "state" / "queue.sqlite3", clock=Clock())


def test_submit_deduplicates_waiting_jobs_and_widens_options(queue: Queue) -> None:
    job, created = queue.submit("apache/flink", 1, "a@example.org")
    again, created_again = queue.submit("apache/flink", 1, "b@example.org", force=True)

    assert created and not created_again
    assert again.id == job.id and again.force and not again.allow_large
    assert again.requested_by == "a@example.org"
    assert queue.position(again) == 1


def test_running_pr_can_be_queued_again(queue: Queue) -> None:
    first, _ = queue.submit("apache/flink", 1, "a")
    assert queue.claim_next().id == first.id

    second, created = queue.submit("apache/flink", 1, "a")

    assert created and second.id != first.id
    assert [j.status for j in queue.active()] == ["running", "queued"]


def test_queue_limit(queue: Queue) -> None:
    queue.submit("apache/flink", 1, "a", max_queued=2)
    queue.submit("apache/flink", 2, "a", max_queued=2)

    with pytest.raises(QueueFullError, match="2 PRs waiting"):
        queue.submit("apache/flink", 3, "a", max_queued=2)
    queue.submit("apache/flink", 2, "a", max_queued=2)  # already waiting: no new slot needed


def test_claim_in_order_and_finish(queue: Queue) -> None:
    a, _ = queue.submit("apache/flink", 1, "x")
    b, _ = queue.submit("apache/flink", 2, "x")
    assert queue.position(b) == 2

    running = queue.claim_next()
    assert running.id == a.id and running.status == "running" and running.attempts == 1
    assert queue.position(queue.get(b.id)) == 1

    done = queue.finish(a.id, "done", "Comments, 2 comments", head_sha="h" * 40, title="T")
    assert (done.status, done.message, done.title) == ("done", "Comments, 2 comments", "T")
    assert done.finished_at and done.finished_at >= done.started_at
    assert queue.latest_for_pr("apache/flink", 1).id == a.id
    assert queue.claim_next().id == b.id
    assert queue.claim_next() is None
    assert [j.pr for j in queue.recent()] == [2, 1]
    with pytest.raises(ValueError):
        queue.finish(b.id, "queued", "no")


def test_recover_requeues_interrupted_jobs_until_max_attempts(queue: Queue) -> None:
    job, _ = queue.submit("apache/flink", 1, "x")
    queue.claim_next()

    assert queue.recover(max_attempts=2) == 1
    assert queue.get(job.id).status == "queued"

    queue.claim_next()  # attempt 2
    queue.recover(max_attempts=2)

    failed = queue.get(job.id)
    assert failed.status == "failed" and failed.message == "Interrupted 2 times; not retried"


def test_requeue_keeps_place_and_attempts(queue: Queue) -> None:
    a, _ = queue.submit("apache/flink", 1, "x")
    queue.submit("apache/flink", 2, "x")
    queue.claim_next()

    again = queue.requeue(a.id, "Waiting: limit.")

    assert (again.status, again.attempts, again.started_at) == ("queued", 0, None)
    assert queue.position(again) == 1 and queue.claim_next().id == a.id


def test_overview_keeps_all_active_jobs(queue: Queue) -> None:
    for pr in range(1, 5):
        queue.submit("apache/flink", pr, "x")
    for _ in range(3):
        queue.finish(queue.claim_next().id, "done", "ok")
    for pr in range(5, 65):
        queue.submit("apache/flink", pr, "x")
    queue.claim_next()

    jobs = queue.overview(finished=2)

    assert [j.pr for j in jobs] == [*range(4, 65), 3, 2]
    assert jobs[0].status == "running"


def test_meta(queue: Queue) -> None:
    assert queue.get_meta("k") is None
    queue.set_meta("k", "1")
    queue.set_meta("k", "2")
    assert queue.get_meta("k") == "2"


def test_stats(queue: Queue) -> None:
    clock = queue._clock
    assert queue.stats(timedelta(days=7)).median_s is None

    for pr, status, minutes in ((1, "done", 1), (2, "done", 3), (3, "done", 5), (4, "failed", 60)):
        job, _ = queue.submit("apache/flink", pr, "x")
        queue.claim_next()
        clock.now += timedelta(minutes=minutes)
        queue.finish(job.id, status, "")
        if pr == 1:
            clock.now += timedelta(days=8)

    stats = queue.stats(timedelta(days=7))
    assert (stats.done, stats.failed) == (2, 1)
    assert stats.median_s == pytest.approx(180, abs=2)
    assert stats.last_done == queue.latest_for_pr("apache/flink", 3).finished_at
