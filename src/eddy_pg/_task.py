"""Tasks: one-off jobs that carry their own payload.

Everything here must match the Go library where it reaches the database: a
task is a River job of kind ``eddy.task`` with args ``{"task": name,
"payload": ...}``, in the base queue or, with max_workers, in
``<base>-task-<name>``.
"""

from __future__ import annotations

from typing import Any

from pydantic import TypeAdapter

from . import _river
from ._db import Session, writing
from ._kind import Seconds, dumps, settings_of
from ._kind import seconds as _seconds


def backoff_after(first: float, longest: float, attempt: int) -> float:
    """How long ``Task(..., backoff=(first, longest))`` waits after the
    ``attempt``-th attempt failed: ``first``, doubling each attempt, never
    more than ``longest``. The same as the Go library's BackoffAfter."""
    wait = first
    for _ in range(max(attempt - 1, 0)):
        if wait >= longest:
            break
        wait *= 2
    return min(wait, longest)


class Task[T]:
    """A kind of one-off job that carries its own payload: send an email,
    report a usage event, deliver an audit record. Where a Kind or a Table
    names an object to converge, and two writes of one object are one
    reconcile, every task enqueued is performed, each with its payload.
    Declare one per kind of task and share it between whoever enqueues and
    the controller:

        emails = eddy_pg.Task("email", Email, attempts=10, backoff=(5, 300))

    The payload must round-trip through JSON with Pydantic, and its JSON must
    match what the Go side declares when the two share tasks.
    """

    def __init__(
        self,
        name: str,
        payload_type: type[T] | Any,
        *,
        priority: int | None = None,
        max_workers: int | None = None,
        attempts: int | None = None,
        backoff: tuple[Seconds, Seconds] | None = None,
        timeout: Seconds | None = None,
    ) -> None:
        """
        priority: River priority 1 (the default, most urgent) to 4.
        max_workers: give the task a queue of its own, ``<queue>-task-<name>``,
            with that many workers.
        attempts: how many times the task is tried before it is given up on;
            River's default (25) when None. Retry does not use an attempt.
        backoff: ``(first, longest)`` in seconds or as timedeltas: wait
            ``first`` after the first failure, twice as long after each one
            after that, never more than ``longest``. River's default backoff
            when None.
        timeout: bound on one attempt, in seconds or as a timedelta; the
            controller's reconcile_timeout when None.
        """
        if not name:
            raise ValueError("Task needs a name")
        if attempts is not None and attempts < 1:
            raise ValueError(f"attempts must be at least 1, got {attempts}")
        waits: tuple[float, float] | None = None
        if backoff is not None:
            first, longest = _seconds(backoff[0]), _seconds(backoff[1])
            if first <= 0 or longest < first:
                raise ValueError(
                    f"backoff {backoff}: first must be positive and longest at least first"
                )
            waits = (first, longest)
        self.name = name
        self.settings = settings_of(priority, max_workers, timeout)
        self.attempts = attempts
        self.backoff = waits
        self._adapter: TypeAdapter[T] = TypeAdapter(payload_type)

    def job(self, payload: T) -> _river.NewTask:
        """The River job that enqueuing ``payload`` inserts."""
        return _river.NewTask(
            task=self.name,
            payload=self._adapter.dump_json(payload).decode(),
            settings=self.settings,
            attempts=self.attempts,
        )

    def decode(self, raw: Any) -> T:
        """The payload from its decoded JSON, as a job's args hold it."""
        return self._adapter.validate_json(dumps(raw))

    def retry_delay(self, attempt: int, errors_so_far: int) -> float:
        """Seconds to wait after the ``attempt``-th attempt failed."""
        if self.backoff is None:
            return _river.retry_delay(errors_so_far)
        return backoff_after(*self.backoff, attempt)

    async def enqueue(self, s: Session, payload: T) -> None:
        """Schedule the task with ``payload``. On a Tx it is performed only
        once the transaction commits, and never when it rolls back; on a DB
        it is enqueued by itself."""
        job = self.job(payload)
        async with writing(s) as (conn, db):
            await _river.insert_tasks(conn, db.queue, [job])
