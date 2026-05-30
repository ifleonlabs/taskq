"""The TaskQueue application: a task registry and the producer API.

Define an app, register functions as tasks, and enqueue calls of them:

    app = TaskQueue("tasks.db")

    @app.task
    def add(a, b):
        return a + b

    add.delay(2, 3)                 # enqueue a call; a worker runs it later
    app.enqueue("add", args=[2, 3]) # equivalent, by task name
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from typing import Any, Callable

from .models import Job, utcnow
from .store import Store


class Task:
    """A registered task: a callable plus the producer-side ``delay`` helper."""

    def __init__(self, app: "TaskQueue", name: str, func: Callable[..., Any],
                 *, max_retries: int = 0, priority: int = 0) -> None:
        self.app = app
        self.name = name
        self.func = func
        self.max_retries = max_retries
        self.priority = priority

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Call the underlying function directly (runs now, in-process)."""
        return self.func(*args, **kwargs)

    def delay(self, *args: Any, **kwargs: Any) -> Job:
        """Enqueue a call with this task's default retry/priority settings."""
        return self.app.enqueue(
            self.name, args=list(args), kwargs=kwargs,
            max_retries=self.max_retries, priority=self.priority,
        )


class TaskQueue:
    """Holds the task registry and the SQLite-backed store."""

    def __init__(self, db_path: str | Path = "taskq.db") -> None:
        self.store = Store(db_path)
        self._tasks: dict[str, Task] = {}

    # --- registration ------------------------------------------------------
    def task(self, _func: Callable | None = None, *, name: str | None = None,
             max_retries: int = 0, priority: int = 0):
        """Register a function as a task. Usable bare or with arguments::

            @app.task
            def f(): ...

            @app.task(max_retries=3, priority=10)
            def g(): ...
        """
        def register(func: Callable[..., Any]) -> Task:
            task_name = name or func.__name__
            if task_name in self._tasks:
                raise ValueError(f"Task '{task_name}' is already registered.")
            task = Task(self, task_name, func, max_retries=max_retries, priority=priority)
            self._tasks[task_name] = task
            return task

        return register(_func) if callable(_func) else register

    def register(self, name: str, func: Callable[..., Any], **kw) -> Task:
        """Imperative registration, equivalent to the decorator form."""
        return self.task(func, name=name, **kw)

    def get_task(self, name: str) -> Task:
        try:
            return self._tasks[name]
        except KeyError:
            raise LookupError(f"No task named '{name}' is registered.") from None

    @property
    def task_names(self) -> list[str]:
        return sorted(self._tasks)

    # --- producer API ------------------------------------------------------
    def enqueue(self, task_name: str, *, args: list | None = None,
                kwargs: dict | None = None, max_retries: int = 0, priority: int = 0,
                delay: float | timedelta = 0) -> Job:
        """Enqueue a job. ``delay`` (seconds or timedelta) defers eligibility."""
        if isinstance(delay, (int, float)):
            delay = timedelta(seconds=delay)
        job = Job(
            task=task_name,
            args=list(args or []),
            kwargs=dict(kwargs or {}),
            max_retries=max_retries,
            priority=priority,
            run_at=utcnow() + delay,
        )
        return self.store.add(job)
