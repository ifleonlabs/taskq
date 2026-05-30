"""Command-line interface for taskq.

Most commands take an APP spec pointing at your :class:`TaskQueue` instance,
written as ``module:attribute`` or ``path/to/file.py:attribute`` — for example
``example_tasks:app``. The worker imports it so your registered tasks are
available; the other commands use it to reach the shared SQLite store.
"""

from __future__ import annotations

import importlib
import importlib.util
import json
import sys
from pathlib import Path

import typer
from rich.console import Console
from rich.table import Table

from .app import TaskQueue
from .models import JobStatus
from .worker import Worker

for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8")  # type: ignore[union-attr]
    except (AttributeError, ValueError):
        pass

app = typer.Typer(
    help="taskq — a small, persistent background job queue backed by SQLite.",
    no_args_is_help=True,
    add_completion=False,
)
console = Console()

APP_ARG = typer.Argument(..., help="Your TaskQueue, as 'module:attr' or 'file.py:attr'.")


def load_app(spec: str) -> TaskQueue:
    """Import and return the TaskQueue named by ``module:attr`` / ``file.py:attr``."""
    if ":" not in spec:
        raise typer.BadParameter("APP must look like 'module:attr' (e.g. 'tasks:app').")
    module_part, attr = spec.rsplit(":", 1)

    if Path("").cwd().as_posix() not in sys.path:
        sys.path.insert(0, str(Path.cwd()))

    if module_part.endswith(".py") or "/" in module_part or "\\" in module_part:
        path = Path(module_part).resolve()
        spec_obj = importlib.util.spec_from_file_location(path.stem, path)
        if spec_obj is None or spec_obj.loader is None:
            raise typer.BadParameter(f"Cannot load module from '{module_part}'.")
        module = importlib.util.module_from_spec(spec_obj)
        spec_obj.loader.exec_module(module)
    else:
        module = importlib.import_module(module_part)

    try:
        instance = getattr(module, attr)
    except AttributeError:
        raise typer.BadParameter(f"'{module_part}' has no attribute '{attr}'.") from None
    if not isinstance(instance, TaskQueue):
        raise typer.BadParameter(f"'{spec}' is not a TaskQueue instance.")
    return instance


_STATUS_STYLE = {
    "queued": "yellow",
    "running": "cyan",
    "success": "green",
    "dead": "red",
}


@app.command()
def worker(
    app_spec: str = APP_ARG,
    burst: bool = typer.Option(False, "--burst", help="Drain the queue, then exit."),
    max_jobs: int = typer.Option(0, "--max-jobs", help="Stop after N jobs (0 = no limit)."),
    backoff_base: float = typer.Option(1.0, "--backoff-base", help="Backoff base seconds."),
    poll: float = typer.Option(0.5, "--poll", help="Idle poll interval (seconds)."),
) -> None:
    """Run a worker that claims and executes jobs."""
    queue = load_app(app_spec)
    w = Worker(queue, backoff_base=backoff_base, poll_interval=poll)

    def log(kind: str, job) -> None:
        colour = {"success": "green", "retry": "yellow", "dead": "red"}[kind]
        detail = f" — {job.error}" if job.error and kind != "success" else ""
        console.print(f"[{colour}]#{job.id} {job.task} {kind}[/{colour}]{detail}")

    if not burst:
        console.print("[bold cyan]Worker started[/bold cyan] (Ctrl+C to stop)")
    try:
        n = w.run(burst=burst, max_jobs=max_jobs or None, on_event=log)
    except KeyboardInterrupt:
        console.print("\n[dim]Stopped.[/dim]")
        return
    if burst:
        console.print(f"[green]Processed {n} job(s).[/green]")


@app.command()
def enqueue(
    app_spec: str = APP_ARG,
    task: str = typer.Argument(..., help="Registered task name."),
    args: str = typer.Option("[]", "--args", help="JSON array of positional args."),
    kwargs: str = typer.Option("{}", "--kwargs", help="JSON object of keyword args."),
    priority: int = typer.Option(0, "--priority", help="Higher runs first."),
    retries: int = typer.Option(0, "--retries", help="Max retries after first failure."),
    delay: float = typer.Option(0, "--delay", help="Seconds to defer eligibility."),
) -> None:
    """Enqueue a job for a registered task."""
    queue = load_app(app_spec)
    job = queue.enqueue(
        task, args=json.loads(args), kwargs=json.loads(kwargs),
        priority=priority, max_retries=retries, delay=delay,
    )
    console.print(f"[green]Enqueued[/green] job #{job.id} → [cyan]{task}[/cyan]")


@app.command()
def status(app_spec: str = APP_ARG) -> None:
    """Show a summary count of jobs by status."""
    queue = load_app(app_spec)
    counts = queue.store.counts()
    table = Table(title="taskq status")
    table.add_column("Status")
    table.add_column("Count", justify="right")
    for name, count in counts.items():
        table.add_row(f"[{_STATUS_STYLE.get(name, 'white')}]{name}[/]", str(count))
    console.print(table)


@app.command()
def jobs(
    app_spec: str = APP_ARG,
    status_filter: str = typer.Option(None, "--status", help="Filter by status."),
    limit: int = typer.Option(20, "--limit", help="Max rows to show."),
) -> None:
    """List recent jobs."""
    queue = load_app(app_spec)
    js = JobStatus(status_filter) if status_filter else None
    rows = queue.store.list(status=js, limit=limit)
    table = Table(title="jobs")
    for col in ("id", "task", "status", "attempts", "run_at", "error"):
        table.add_column(col)
    for job in rows:
        style = _STATUS_STYLE.get(job.status.value, "white")
        table.add_row(
            str(job.id), job.task, f"[{style}]{job.status}[/]",
            f"{job.attempts}/{1 + job.max_retries}",
            job.run_at.strftime("%H:%M:%S") if job.run_at else "",
            (job.error or "").splitlines()[0] if job.error else "",
        )
    console.print(table)


@app.command()
def purge(
    app_spec: str = APP_ARG,
    status_filter: str = typer.Option(None, "--status", help="Only purge this status."),
) -> None:
    """Delete jobs (all, or only a given status)."""
    queue = load_app(app_spec)
    js = JobStatus(status_filter) if status_filter else None
    removed = queue.store.purge(status=js)
    console.print(f"[green]Purged {removed} job(s).[/green]")


if __name__ == "__main__":
    app()
