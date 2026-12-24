"""The review queue: a small SQLite database shared by the web UI and the worker.

The web process adds jobs and reads their status; the worker claims one job at
a time and records the outcome. SQLite in WAL mode handles the two processes;
every write runs in a ``BEGIN IMMEDIATE`` transaction.

Each job has a public ``message`` (shown on the website) and a private
``detail`` (error output, only for `flink-reviewer queue` and the logs).
"""

from __future__ import annotations

import sqlite3
import statistics
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from flink_reviewer.config import Config

JobStatus = Literal["queued", "running", "done", "skipped", "failed"]
FINAL_STATUSES = ("done", "skipped", "failed")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    repo TEXT NOT NULL,
    pr INTEGER NOT NULL,
    status TEXT NOT NULL
        CHECK (status IN ('queued', 'running', 'done', 'skipped', 'failed')),
    force INTEGER NOT NULL DEFAULT 0,
    allow_large INTEGER NOT NULL DEFAULT 0,
    requested_by TEXT NOT NULL,
    submitted_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    title TEXT,
    head_sha TEXT,
    message TEXT,
    detail TEXT
);
CREATE INDEX IF NOT EXISTS jobs_by_status ON jobs (status, id);
CREATE INDEX IF NOT EXISTS jobs_by_pr ON jobs (repo, pr, id);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""


class QueueFullError(RuntimeError):
    pass


@dataclass(frozen=True)
class Job:
    id: int
    repo: str
    pr: int
    status: JobStatus
    force: bool
    allow_large: bool
    requested_by: str
    submitted_at: str
    started_at: str | None
    finished_at: str | None
    attempts: int
    title: str | None
    head_sha: str | None
    message: str | None
    detail: str | None

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> Job:
        values = dict(row)
        values["force"] = bool(values["force"])
        values["allow_large"] = bool(values["allow_large"])
        return cls(**values)

    @property
    def active(self) -> bool:
        return self.status in ("queued", "running")


@dataclass(frozen=True)
class QueueStats:
    done: int  # in the asked period, like failed
    failed: int
    median_s: float | None  # run time of the last 50 completed reviews
    last_done: str | None


def _now() -> datetime:
    return datetime.now(UTC)


def open_queue(config: Config) -> Queue:
    return Queue(config.paths.state_dir / "queue.sqlite3")


class Queue:
    def __init__(self, path: Path, clock: Callable[[], datetime] = _now) -> None:
        self.path = path
        self._clock = clock
        path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(_SCHEMA)

    # -- submitting --------------------------------------------------------

    def submit(
        self,
        repo: str,
        pr: int,
        requested_by: str,
        *,
        force: bool = False,
        allow_large: bool = False,
        max_queued: int | None = None,
    ) -> tuple[Job, bool]:
        """Queue a review. Returns (job, created).

        A PR that is already waiting is not queued twice; its options are
        widened instead. A PR whose review is running can be queued again (the
        PR may have changed since the run started).
        """
        with self._transaction() as db:
            row = db.execute(
                "SELECT * FROM jobs WHERE repo = ? AND pr = ? AND status = 'queued'",
                (repo, pr),
            ).fetchone()
            if row:
                db.execute(
                    "UPDATE jobs SET force = force OR ?, allow_large = allow_large OR ? "
                    "WHERE id = ?",
                    (force, allow_large, row["id"]),
                )
                return self._get(db, row["id"]), False
            if max_queued is not None:
                (waiting,) = db.execute(
                    "SELECT COUNT(*) FROM jobs WHERE status = 'queued'"
                ).fetchone()
                if waiting >= max_queued:
                    raise QueueFullError(f"the queue is full ({waiting} PRs waiting)")
            cursor = db.execute(
                "INSERT INTO jobs (repo, pr, status, force, allow_large, requested_by, "
                "submitted_at) VALUES (?, ?, 'queued', ?, ?, ?, ?)",
                (repo, pr, force, allow_large, requested_by, self._timestamp()),
            )
            return self._get(db, cursor.lastrowid), True

    # -- worker side -------------------------------------------------------

    def claim_next(self) -> Job | None:
        """Mark the oldest waiting job as running and return it."""
        with self._transaction() as db:
            row = db.execute(
                "SELECT id FROM jobs WHERE status = 'queued' ORDER BY id LIMIT 1"
            ).fetchone()
            if row is None:
                return None
            db.execute(
                "UPDATE jobs SET status = 'running', started_at = ?, finished_at = NULL, "
                "attempts = attempts + 1 WHERE id = ?",
                (self._timestamp(), row["id"]),
            )
            return self._get(db, row["id"])

    def describe(self, job_id: int, title: str, head_sha: str) -> None:
        """Store what the worker learned about the PR, so that the website can show
        it while the review runs."""
        with self._transaction() as db:
            db.execute(
                "UPDATE jobs SET title = ?, head_sha = ? WHERE id = ?", (title, head_sha, job_id)
            )

    def finish(
        self,
        job_id: int,
        status: JobStatus,
        message: str,
        *,
        detail: str | None = None,
        head_sha: str | None = None,
        title: str | None = None,
    ) -> Job:
        if status not in FINAL_STATUSES:
            raise ValueError(f"not a final status: {status}")
        with self._transaction() as db:
            db.execute(
                "UPDATE jobs SET status = ?, message = ?, detail = ?, finished_at = ?, "
                "head_sha = COALESCE(?, head_sha), title = COALESCE(?, title) WHERE id = ?",
                (status, message, detail, self._timestamp(), head_sha, title, job_id),
            )
            return self._get(db, job_id)

    def requeue(self, job_id: int, message: str, meta: dict[str, str] | None = None) -> Job:
        """Put a running job back at its place in the queue (it keeps its id, so
        it runs next). Doesn't count as an attempt. ``meta`` is stored in the
        same transaction."""
        with self._transaction() as db:
            db.execute(
                "UPDATE jobs SET status = 'queued', started_at = NULL, message = ?, "
                "attempts = MAX(attempts - 1, 0) WHERE id = ?",
                (message, job_id),
            )
            for key, value in (meta or {}).items():
                self._put_meta(db, key, value)
            return self._get(db, job_id)

    def recover(self, max_attempts: int) -> int:
        """After a worker restart: requeue interrupted jobs, or fail them if they
        were interrupted too often. Returns the number of jobs touched."""
        with self._transaction() as db:
            failed = db.execute(
                "UPDATE jobs SET status = 'failed', finished_at = ?, "
                "message = 'Interrupted ' || attempts || ' times; not retried' "
                "WHERE status = 'running' AND attempts >= ?",
                (self._timestamp(), max_attempts),
            ).rowcount
            requeued = db.execute(
                "UPDATE jobs SET status = 'queued', started_at = NULL WHERE status = 'running'"
            ).rowcount
        return failed + requeued

    # -- reading -----------------------------------------------------------

    def get(self, job_id: int) -> Job | None:
        with self._connect() as db:
            row = db.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            return Job.from_row(row) if row else None

    def latest_for_pr(self, repo: str, pr: int) -> Job | None:
        with self._connect() as db:
            row = db.execute(
                "SELECT * FROM jobs WHERE repo = ? AND pr = ? ORDER BY id DESC LIMIT 1",
                (repo, pr),
            ).fetchone()
            return Job.from_row(row) if row else None

    def active(self) -> list[Job]:
        """Running jobs first, then waiting jobs in queue order."""
        with self._connect() as db:
            rows = db.execute(
                "SELECT * FROM jobs WHERE status IN ('running', 'queued') "
                "ORDER BY status = 'queued', id"
            ).fetchall()
            return [Job.from_row(r) for r in rows]

    def overview(self, finished: int = 50) -> list[Job]:
        """All active jobs (running first, then in queue order), followed by the
        newest ``finished`` completed ones."""
        with self._connect() as db:
            rows = db.execute(
                "SELECT * FROM jobs WHERE status IN ('running', 'queued') OR id IN ("
                "SELECT id FROM jobs WHERE status NOT IN ('running', 'queued') "
                "ORDER BY id DESC LIMIT ?) "
                "ORDER BY CASE status WHEN 'running' THEN 0 WHEN 'queued' THEN 1 ELSE 2 END, "
                "CASE status WHEN 'queued' THEN id ELSE -id END",
                (finished,),
            ).fetchall()
            return [Job.from_row(r) for r in rows]

    def stats(self, period: timedelta) -> QueueStats:
        since = (self._clock().astimezone(UTC) - period).isoformat(timespec="seconds")
        with self._connect() as db:
            counts = dict(
                db.execute(
                    "SELECT status, COUNT(*) FROM jobs WHERE finished_at >= ? "
                    "AND status IN ('done', 'failed') GROUP BY status",
                    (since,),
                ).fetchall()
            )
            done = db.execute(
                "SELECT started_at, finished_at FROM jobs WHERE status = 'done' "
                "AND started_at IS NOT NULL ORDER BY finished_at DESC LIMIT 50"
            ).fetchall()
        times = [
            (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds()
            for start, end in done
        ]
        return QueueStats(
            done=counts.get("done", 0),
            failed=counts.get("failed", 0),
            median_s=statistics.median(times) if times else None,
            last_done=done[0]["finished_at"] if done else None,
        )

    def recent(self, limit: int = 50) -> list[Job]:
        with self._connect() as db:
            rows = db.execute("SELECT * FROM jobs ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
            return [Job.from_row(r) for r in rows]

    def position(self, job: Job) -> int:
        """1-based place of a waiting job in the queue (0 if it isn't waiting)."""
        if job.status != "queued":
            return 0
        with self._connect() as db:
            (ahead,) = db.execute(
                "SELECT COUNT(*) FROM jobs WHERE status = 'queued' AND id < ?", (job.id,)
            ).fetchone()
            return ahead + 1

    # -- worker status (heartbeat) -----------------------------------------

    def set_meta(self, key: str, value: str) -> None:
        with self._transaction() as db:
            self._put_meta(db, key, value)

    def get_meta(self, key: str) -> str | None:
        with self._connect() as db:
            row = db.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
            return row["value"] if row else None

    # -- internals ---------------------------------------------------------

    def _timestamp(self) -> str:
        return self._clock().astimezone(UTC).isoformat(timespec="seconds")

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA busy_timeout = 10000")
            yield db
        finally:
            db.close()

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
            except BaseException:
                db.execute("ROLLBACK")
                raise
            db.execute("COMMIT")

    @staticmethod
    def _put_meta(db: sqlite3.Connection, key: str, value: str) -> None:
        db.execute(
            "INSERT INTO meta (key, value) VALUES (?, ?) "
            "ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            (key, value),
        )

    @staticmethod
    def _get(db: sqlite3.Connection, job_id: int | None) -> Job:
        row = db.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if row is None:
            raise KeyError(job_id)
        return Job.from_row(row)
