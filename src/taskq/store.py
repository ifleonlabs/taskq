"""SQLite-backed persistence and the atomic claim that makes it a real queue.

A queue needs exactly-once handoff: when several workers poll at the same time,
only one may claim any given job. We get that here with ``BEGIN IMMEDIATE``
(which takes SQLite's reserved write lock) around a select-then-update, so
concurrent claims serialize instead of double-dispatching.
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Iterator

from .models import Job, JobStatus, to_iso, utcnow

_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    task        TEXT    NOT NULL,
    args        TEXT    NOT NULL DEFAULT '[]',
    kwargs      TEXT    NOT NULL DEFAULT '{}',
    status      TEXT    NOT NULL DEFAULT 'queued',
    priority    INTEGER NOT NULL DEFAULT 0,
    attempts    INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 0,
    run_at      TEXT    NOT NULL,
    created_at  TEXT    NOT NULL,
    started_at  TEXT,
    finished_at TEXT,
    result      TEXT,
    error       TEXT
);
CREATE INDEX IF NOT EXISTS idx_jobs_claim ON jobs (status, run_at, priority);
"""


class Store:
    """All queue persistence. Each operation uses a short-lived connection so
    the store is safe to share across threads and processes on one machine."""

    def __init__(self, path: str | Path = "taskq.db") -> None:
        self.path = str(path)
        self._init_db()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.path, timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA busy_timeout=30000")
            yield conn
        finally:
            conn.close()

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.executescript(_SCHEMA)

    # --- producer side -----------------------------------------------------
    def add(self, job: Job) -> Job:
        """Insert a new job and return it with its assigned id."""
        row = job.to_row()
        with self._connect() as conn:
            cur = conn.execute(
                """INSERT INTO jobs
                   (task, args, kwargs, status, priority, attempts, max_retries,
                    run_at, created_at)
                   VALUES (:task, :args, :kwargs, :status, :priority, :attempts,
                           :max_retries, :run_at, :created_at)""",
                row,
            )
            job.id = cur.lastrowid
        return job

    # --- worker side -------------------------------------------------------
    def claim_next(self, *, now: datetime | None = None) -> Job | None:
        """Atomically claim the next eligible job, or return None if there is none.

        Eligible = QUEUED and ``run_at <= now``. Highest priority first, then
        oldest. The claimed job is marked RUNNING with an incremented attempt
        count before the lock is released.
        """
        now = now or utcnow()
        now_iso = to_iso(now)
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                pick = conn.execute(
                    """SELECT id FROM jobs
                       WHERE status = ? AND run_at <= ?
                       ORDER BY priority DESC, id ASC
                       LIMIT 1""",
                    (JobStatus.QUEUED.value, now_iso),
                ).fetchone()
                if pick is None:
                    conn.execute("COMMIT")
                    return None
                conn.execute(
                    """UPDATE jobs
                       SET status = ?, started_at = ?, attempts = attempts + 1
                       WHERE id = ?""",
                    (JobStatus.RUNNING.value, now_iso, pick["id"]),
                )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
            return self.get(pick["id"])

    def mark_success(self, job_id: int, result_json: str | None) -> None:
        with self._connect() as conn:
            conn.execute(
                """UPDATE jobs SET status = ?, result = ?, error = NULL,
                          finished_at = ? WHERE id = ?""",
                (JobStatus.SUCCESS.value, result_json, to_iso(utcnow()), job_id),
            )

    def mark_retry(self, job_id: int, *, error: str, delay: timedelta) -> None:
        """Return a failed job to the queue, eligible again after ``delay``."""
        run_at = to_iso(utcnow() + delay)
        with self._connect() as conn:
            conn.execute(
                """UPDATE jobs SET status = ?, error = ?, run_at = ?,
                          started_at = NULL WHERE id = ?""",
                (JobStatus.QUEUED.value, error, run_at, job_id),
            )

    def mark_dead(self, job_id: int, *, error: str) -> None:
        with self._connect() as conn:
            conn.execute(
                """UPDATE jobs SET status = ?, error = ?, finished_at = ?
                   WHERE id = ?""",
                (JobStatus.DEAD.value, error, to_iso(utcnow()), job_id),
            )

    # --- queries -----------------------------------------------------------
    def get(self, job_id: int) -> Job | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            return Job.from_row(row) if row else None

    def list(self, *, status: JobStatus | None = None, limit: int = 100) -> list[Job]:
        query = "SELECT * FROM jobs"
        params: list = []
        if status is not None:
            query += " WHERE status = ?"
            params.append(status.value)
        query += " ORDER BY id DESC LIMIT ?"
        params.append(limit)
        with self._connect() as conn:
            return [Job.from_row(r) for r in conn.execute(query, params).fetchall()]

    def counts(self) -> dict[str, int]:
        """Return a status -> count summary (every status present, zero-filled)."""
        result = {s.value: 0 for s in JobStatus}
        with self._connect() as conn:
            for row in conn.execute("SELECT status, COUNT(*) AS n FROM jobs GROUP BY status"):
                result[row["status"]] = row["n"]
        return result

    def purge(self, *, status: JobStatus | None = None) -> int:
        """Delete jobs (all, or only those in ``status``); returns rows removed."""
        with self._connect() as conn:
            if status is None:
                cur = conn.execute("DELETE FROM jobs")
            else:
                cur = conn.execute("DELETE FROM jobs WHERE status = ?", (status.value,))
            return cur.rowcount
