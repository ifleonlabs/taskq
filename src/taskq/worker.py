"""The consumer side: a worker that claims jobs and runs them.

Retry policy: a job is allowed ``1 + max_retries`` total attempts. After a
failed attempt it goes back to the queue with an exponential backoff delay
(``backoff_base * 2**(attempt-1)``, capped at ``backoff_max``); once attempts
are exhausted it is marked DEAD with the last error.
"""

from __future__ import annotations

import json
import time
import traceback
from datetime import timedelta

from .app import TaskQueue
from .models import Job


class Worker:
    def __init__(self, app: TaskQueue, *, backoff_base: float = 1.0,
                 backoff_max: float = 300.0, poll_interval: float = 0.5) -> None:
        self.app = app
        self.store = app.store
        self.backoff_base = backoff_base
        self.backoff_max = backoff_max
        self.poll_interval = poll_interval
        self._stop = False

    def stop(self) -> None:
        """Ask a running ``run()`` loop to exit after the current job."""
        self._stop = True

    def run(self, *, burst: bool = False, max_jobs: int | None = None, on_event=None) -> int:
        """Process jobs until stopped. Returns the number of jobs processed.

        - ``burst``: drain the queue and return as soon as it is empty (no
          sleeping). Ideal for tests and one-shot batch runs.
        - ``max_jobs``: stop after processing this many jobs.
        - ``on_event(kind, job)``: optional callback; ``kind`` is one of
          ``"success"``, ``"retry"``, ``"dead"``.
        """
        self._stop = False
        processed = 0
        while not self._stop:
            if max_jobs is not None and processed >= max_jobs:
                break
            job = self.store.claim_next()
            if job is None:
                if burst:
                    break
                time.sleep(self.poll_interval)
                continue
            self._run_one(job, on_event)
            processed += 1
        return processed

    def _run_one(self, job: Job, on_event=None) -> None:
        assert job.id is not None
        try:
            task = self.app.get_task(job.task)
            result = task.func(*job.args, **job.kwargs)
        except Exception as exc:  # task missing OR task raised
            self._handle_failure(job, exc, on_event)
            return
        self.store.mark_success(job.id, _encode_result(result))
        if on_event:
            on_event("success", self.store.get(job.id))

    def _handle_failure(self, job: Job, exc: Exception, on_event=None) -> None:
        assert job.id is not None
        error = "".join(traceback.format_exception_only(type(exc), exc)).strip()
        if job.attempts <= job.max_retries:
            delay = self._backoff(job.attempts)
            self.store.mark_retry(job.id, error=error, delay=delay)
            kind = "retry"
        else:
            self.store.mark_dead(job.id, error=error)
            kind = "dead"
        if on_event:
            on_event(kind, self.store.get(job.id))

    def _backoff(self, attempt: int) -> timedelta:
        seconds = min(self.backoff_base * (2 ** (attempt - 1)), self.backoff_max)
        return timedelta(seconds=seconds)


def _encode_result(result) -> str | None:
    """JSON-encode a task's return value, falling back to its repr."""
    if result is None:
        return None
    try:
        return json.dumps(result)
    except (TypeError, ValueError):
        return json.dumps(repr(result))
