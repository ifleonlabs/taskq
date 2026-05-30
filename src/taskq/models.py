"""Core data types for taskq."""

from __future__ import annotations

import enum
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


class JobStatus(str, enum.Enum):
    """The lifecycle states a job moves through."""

    QUEUED = "queued"      # waiting to be claimed (also used while awaiting a retry)
    RUNNING = "running"    # claimed by a worker, currently executing
    SUCCESS = "success"    # finished, result stored
    DEAD = "dead"          # failed and exhausted all retries

    def __str__(self) -> str:  # so it formats as the bare value in tables/logs
        return self.value


def utcnow() -> datetime:
    """Timezone-aware current UTC time (single source of truth for timestamps)."""
    return datetime.now(timezone.utc)


def to_iso(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt is not None else None


def from_iso(text: str | None) -> datetime | None:
    return datetime.fromisoformat(text) if text else None


@dataclass
class Job:
    """A unit of work: a registered task name plus its serialized arguments."""

    task: str
    args: list[Any] = field(default_factory=list)
    kwargs: dict[str, Any] = field(default_factory=dict)
    id: int | None = None
    status: JobStatus = JobStatus.QUEUED
    priority: int = 0            # higher runs first
    attempts: int = 0           # how many times execution has started
    max_retries: int = 0        # additional attempts allowed after the first failure
    run_at: datetime = field(default_factory=utcnow)  # not eligible until this time
    created_at: datetime = field(default_factory=utcnow)
    started_at: datetime | None = None
    finished_at: datetime | None = None
    result: Any = None
    error: str | None = None

    @property
    def attempts_left(self) -> int:
        return max(0, self.max_retries - (self.attempts - 1))

    def to_row(self) -> dict[str, Any]:
        """Flatten to a dict of SQLite-storable column values."""
        return {
            "id": self.id,
            "task": self.task,
            "args": json.dumps(self.args),
            "kwargs": json.dumps(self.kwargs),
            "status": self.status.value,
            "priority": self.priority,
            "attempts": self.attempts,
            "max_retries": self.max_retries,
            "run_at": to_iso(self.run_at),
            "created_at": to_iso(self.created_at),
            "started_at": to_iso(self.started_at),
            "finished_at": to_iso(self.finished_at),
            "result": json.dumps(self.result) if self.result is not None else None,
            "error": self.error,
        }

    @classmethod
    def from_row(cls, row: Any) -> "Job":
        """Rebuild a Job from a sqlite3.Row (or any mapping)."""
        return cls(
            id=row["id"],
            task=row["task"],
            args=json.loads(row["args"]),
            kwargs=json.loads(row["kwargs"]),
            status=JobStatus(row["status"]),
            priority=row["priority"],
            attempts=row["attempts"],
            max_retries=row["max_retries"],
            run_at=from_iso(row["run_at"]),
            created_at=from_iso(row["created_at"]),
            started_at=from_iso(row["started_at"]),
            finished_at=from_iso(row["finished_at"]),
            result=json.loads(row["result"]) if row["result"] is not None else None,
            error=row["error"],
        )
