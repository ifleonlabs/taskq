"""A demo task module. Try it:

    python main.py enqueue example_tasks:app add --args '[2, 3]'
    python main.py enqueue example_tasks:app slow_double --args '[21]'
    python main.py worker example_tasks:app --burst
    python main.py status example_tasks:app
"""

from __future__ import annotations

import time

from taskq import TaskQueue

app = TaskQueue("taskq-demo.db")


@app.task
def add(a: int, b: int) -> int:
    return a + b


@app.task
def slow_double(n: int) -> int:
    time.sleep(0.2)  # pretend this is real work
    return n * 2


@app.task(max_retries=3)
def sometimes_fails(name: str) -> str:
    # Fails unless asked nicely — handy for watching the retry/backoff flow.
    if name != "please":
        raise RuntimeError(f"{name!r} is not the magic word")
    return "thank you"
