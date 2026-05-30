# taskq

A small, **persistent background job queue** backed by SQLite. Enqueue work from one process, run it in a worker somewhere else — with retries, exponential backoff, scheduled/delayed jobs, and priorities. No Redis, no broker to install: the queue *is* a SQLite file.

This is **project #10** in a progressive Python series — the advanced-but-classic backend pattern the earlier projects hadn't touched: a **producer/consumer queue** with durable state and safe concurrent dispatch.

## Why SQLite as the broker?

Real queues need *exactly-once handoff*: when several workers poll at the same moment, only one may claim a given job. taskq gets that with `BEGIN IMMEDIATE` (SQLite's reserved write lock) wrapped around a select-then-update, so concurrent claims serialize instead of double-dispatching. That makes the whole thing self-contained and **fully testable offline** — including the no-double-dispatch guarantee, which the test suite verifies with four workers racing over 50 jobs.

## Install

```bash
git clone https://github.com/ifleonlabs/taskq.git
cd taskq
uv sync
```

## Use it

Define an app and register tasks (`example_tasks.py`):

```python
from taskq import TaskQueue

app = TaskQueue("taskq.db")

@app.task
def add(a, b):
    return a + b

@app.task(max_retries=3)
def sometimes_fails(name):
    if name != "please":
        raise RuntimeError("not the magic word")
    return "thank you"
```

Enqueue jobs (the producer):

```python
add.delay(2, 3)                              # enqueue a call
app.enqueue("add", args=[2, 3], priority=10) # same thing, by name
app.enqueue("add", args=[1, 1], delay=60)    # run no sooner than 60s from now
```

Run a worker (the consumer):

```python
from taskq import Worker

Worker(app).run()              # poll forever
Worker(app).run(burst=True)    # drain the queue, then return (great for batch/cron)
```

## CLI

Point each command at your `TaskQueue` with a `module:attribute` spec:

```bash
taskq enqueue example_tasks:app add --args '[2, 3]'
taskq enqueue example_tasks:app sometimes_fails --args '["wrong"]' --retries 2
taskq worker  example_tasks:app --burst       # process everything, then exit
taskq worker  example_tasks:app               # long-running worker
taskq status  example_tasks:app               # counts by status
taskq jobs    example_tasks:app --status dead # inspect jobs
taskq purge   example_tasks:app --status success
```

Example worker output:

```
#1 add success
#2 slow_double success
#3 sometimes_fails retry — RuntimeError: 'wrong' is not the magic word
#3 sometimes_fails retry — RuntimeError: 'wrong' is not the magic word
#3 sometimes_fails dead  — RuntimeError: 'wrong' is not the magic word
```

## How it works

- **Job lifecycle:** `queued → running → success`, or on error `running → queued` (a retry, deferred by backoff) until attempts run out, then `dead`.
- **Retries:** a job gets `1 + max_retries` total attempts. After a failure it returns to the queue with `run_at = now + backoff_base * 2**(attempt-1)` (capped at `backoff_max`).
- **Scheduling:** `delay=` sets a future `run_at`; a job is only claimable once `run_at <= now`.
- **Priority:** higher `priority` is claimed first, ties broken oldest-first.
- **Durability:** everything lives in the `jobs` table; kill the worker mid-run and the job is reclaimable. WAL mode keeps reads and writes from blocking each other.

## Job states

| State | Meaning |
|---|---|
| `queued` | waiting to be claimed (also while awaiting a retry) |
| `running` | claimed by a worker, executing now |
| `success` | finished; return value stored in `result` |
| `dead` | failed and exhausted all retries; last error in `error` |

## Development

```bash
uv sync
uv run pytest        # 15 tests, fully offline — including concurrent-claim safety
```

## Project layout

```
taskq/
├── pyproject.toml
├── main.py              # run the CLI without installing
├── example_tasks.py     # demo task module
├── src/taskq/
│   ├── models.py        # Job + JobStatus + timestamp helpers
│   ├── store.py         # SQLite persistence + the atomic claim
│   ├── app.py           # TaskQueue: @task registry + enqueue/delay
│   ├── worker.py        # claim/execute loop, retries, backoff
│   └── cli.py           # Typer CLI
└── tests/
```

## License

MIT
