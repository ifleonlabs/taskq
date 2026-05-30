"""Offline tests for taskq — file-backed SQLite in a tmp dir, burst workers."""

from __future__ import annotations

import threading
from datetime import timedelta

import pytest

from taskq import JobStatus, TaskQueue, Worker
from taskq.models import utcnow


@pytest.fixture
def app(tmp_path):
    """A fresh TaskQueue with a few registered tasks and a temp database."""
    queue = TaskQueue(tmp_path / "test.db")

    @queue.task
    def add(a, b):
        return a + b

    @queue.task(max_retries=2)
    def always_fails():
        raise ValueError("nope")

    @queue.task
    def returns_set():
        return {1, 2, 3}  # not JSON-serializable on purpose

    # A task that fails on its first attempt and then succeeds.
    state = {"calls": 0}

    @queue.task(max_retries=3)
    def fail_once():
        state["calls"] += 1
        if state["calls"] == 1:
            raise RuntimeError("first try")
        return "recovered"

    queue._state = state  # expose for assertions
    return queue


def burst(app, **kw) -> int:
    """Drain the queue with a zero-backoff worker (retries are instantly due)."""
    return Worker(app, backoff_base=0.0, **kw).run(burst=True)


# --- enqueue / registry --------------------------------------------------
def test_enqueue_creates_queued_job(app):
    job = app.enqueue("add", args=[2, 3])
    assert job.id is not None
    stored = app.store.get(job.id)
    assert stored.status is JobStatus.QUEUED
    assert stored.task == "add" and stored.args == [2, 3]


def test_task_delay_helper(app):
    job = app.get_task("add").delay(5, 6)
    assert app.store.get(job.id).args == [5, 6]


def test_calling_task_runs_inline(app):
    assert app.get_task("add")(4, 4) == 8


def test_duplicate_registration_rejected(app):
    with pytest.raises(ValueError):
        app.task(lambda: None, name="add")


# --- execution -----------------------------------------------------------
def test_worker_runs_job_and_stores_result(app):
    job = app.enqueue("add", args=[10, 20])
    assert burst(app) == 1
    done = app.store.get(job.id)
    assert done.status is JobStatus.SUCCESS
    assert done.result == 30
    assert done.finished_at is not None


def test_unregistered_task_dies(app):
    job = app.enqueue("ghost")
    burst(app)
    dead = app.store.get(job.id)
    assert dead.status is JobStatus.DEAD
    assert "ghost" in dead.error


def test_non_json_result_falls_back_to_repr(app):
    job = app.enqueue("returns_set")
    burst(app)
    done = app.store.get(job.id)
    assert done.status is JobStatus.SUCCESS
    assert "1" in done.result and "2" in done.result  # repr of the set


# --- retries & backoff ---------------------------------------------------
def test_job_retries_then_succeeds(app):
    job = app.enqueue("fail_once", max_retries=3)
    processed = burst(app)
    done = app.store.get(job.id)
    assert done.status is JobStatus.SUCCESS
    assert done.result == "recovered"
    assert done.attempts == 2          # failed once, then succeeded
    assert processed == 2              # the worker handled it across two claims


def test_job_dies_after_exhausting_retries(app):
    job = app.enqueue("always_fails", max_retries=2)
    burst(app)
    dead = app.store.get(job.id)
    assert dead.status is JobStatus.DEAD
    assert dead.attempts == 3          # 1 initial + 2 retries
    assert "nope" in dead.error


def test_backoff_delay_defers_retry(app):
    # With a real backoff base the retry is scheduled into the future, so a
    # burst worker leaves the job queued rather than retrying immediately.
    job = app.enqueue("always_fails", max_retries=2)
    Worker(app, backoff_base=60.0).run(burst=True)
    pending = app.store.get(job.id)
    assert pending.status is JobStatus.QUEUED
    assert pending.run_at > utcnow()


# --- claim semantics -----------------------------------------------------
def test_priority_is_claimed_first(app):
    app.enqueue("add", args=[1, 1], priority=0)
    high = app.enqueue("add", args=[9, 9], priority=10)
    claimed = app.store.claim_next()
    assert claimed.id == high.id


def test_delayed_job_not_eligible_yet(app):
    app.enqueue("add", args=[1, 1], delay=timedelta(seconds=60))
    assert app.store.claim_next() is None
    # ...but it is claimable once its run_at has passed.
    future = utcnow() + timedelta(seconds=120)
    assert app.store.claim_next(now=future) is not None


def test_claim_marks_running_and_increments_attempts(app):
    app.enqueue("add", args=[1, 1])
    claimed = app.store.claim_next()
    assert claimed.status is JobStatus.RUNNING
    assert claimed.attempts == 1
    assert app.store.claim_next() is None  # nothing else claimable


# --- concurrency: no double-dispatch -------------------------------------
def test_concurrent_workers_each_job_runs_once(app):
    for _ in range(50):
        app.enqueue("add", args=[1, 1])

    counts = []
    threads = [threading.Thread(target=lambda: counts.append(burst(app))) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # Every job ran exactly once: total processed equals jobs enqueued,
    # and all of them are in SUCCESS.
    assert sum(counts) == 50
    assert app.store.counts()["success"] == 50


# --- queries -------------------------------------------------------------
def test_counts_and_list_and_purge(app):
    app.enqueue("add", args=[1, 1])
    app.enqueue("add", args=[2, 2])
    burst(app)
    assert app.store.counts()["success"] == 2
    assert len(app.store.list(status=JobStatus.SUCCESS)) == 2
    assert app.store.purge(status=JobStatus.SUCCESS) == 2
    assert app.store.counts()["success"] == 0
