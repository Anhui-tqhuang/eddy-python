"""Tests that need no database."""

from __future__ import annotations

from datetime import timedelta
from typing import Annotated, Any
from uuid import UUID

import pytest
from hamcrest import (
    assert_that,
    calling,
    close_to,
    equal_to,
    is_,
    less_than_or_equal_to,
    matches_regexp,
    none,
    raises,
)
from pydantic import BaseModel

import eddy_pg
from eddy_pg import _kind, _river
from eddy_pg._kind import Settings, fnv64a_signed, queue_for

pytestmark = pytest.mark.unit

RIVER_QUEUE_NAME = r"^(?:[a-z0-9])+(?:[_|\-]?[a-z0-9]+)*$"


# The expected names are the ones the Go library produces for the same input.
@pytest.mark.parametrize(
    ("kind", "settings", "expected"),
    [
        ("apps", Settings(), "eddy"),
        ("apps", Settings(priority=3), "eddy"),
        ("apps", Settings(max_workers=2), "eddy-apps"),
        ("Billing.Invoices", Settings(max_workers=1), "eddy-billing_invoices"),
        ("__a--b..c__", Settings(max_workers=1), "eddy-a_b_c"),
        ("***", Settings(max_workers=1), "eddy-e22c13cd"),
    ],
)
def test_queue_for_various_kinds_matches_go_naming(
    kind: str, settings: Settings, expected: str
) -> None:
    name = queue_for("eddy", kind, settings)
    assert_that(name, equal_to(expected))
    assert_that(name, matches_regexp(RIVER_QUEUE_NAME))


def test_queue_for_long_kind_stays_within_limit_and_distinct() -> None:
    long = queue_for("eddy", "a_very_long_kind_name" * 5, Settings(max_workers=1))
    other = queue_for("eddy", "a_very_long_kind_name" * 5 + "x", Settings(max_workers=1))
    assert_that(len(long), less_than_or_equal_to(_kind.MAX_QUEUE_NAME))
    assert_that(long, matches_regexp(RIVER_QUEUE_NAME))
    assert_that(long == other, is_(False))


def test_fnv64a_signed_known_vectors_match_reference() -> None:
    assert_that(fnv64a_signed(b""), equal_to(0xCBF29CE484222325 - (1 << 64)))
    assert_that(fnv64a_signed(b"a"), equal_to(0xAF63DC4C8601EC8C - (1 << 64)))


@pytest.mark.parametrize(
    "kwargs",
    [{"priority": 0}, {"priority": 5}, {"max_workers": 0}, {"timeout": 0}, {"timeout": -1}],
)
def test_settings_out_of_range_raises_value_error(kwargs: dict[str, int]) -> None:
    assert_that(calling(Settings).with_args(**kwargs), raises(ValueError))


def test_kind_of_encodes_id_as_json() -> None:
    uid = UUID("6f1c1e2a-0000-4000-8000-000000000001")
    assert_that(str(eddy_pg.Kind("team", int).of(42)), equal_to("team/42"))
    assert_that(str(eddy_pg.Kind("org").of("acme")), equal_to('org/"acme"'))
    assert_that(str(eddy_pg.Kind("app", UUID).of(uid)), equal_to(f'app/"{uid}"'))
    assert_that(calling(eddy_pg.Kind).with_args(""), raises(ValueError))


def test_timeout_accepts_seconds_and_timedelta_on_every_declaration() -> None:
    assert_that(eddy_pg.Kind("k", timeout=90).settings.timeout, equal_to(90.0))
    assert_that(
        eddy_pg.Table(_Row, "rows", timeout=timedelta(minutes=2)).settings.timeout,
        equal_to(120.0),
    )
    assert_that(eddy_pg.Task("t", _Note, timeout=5).settings.timeout, equal_to(5.0))
    assert_that(eddy_pg.Kind("k").settings.timeout, equal_to(None))


def test_retry_accepts_seconds_and_timedelta() -> None:
    assert_that(eddy_pg.Retry(15).after, equal_to(15.0))
    assert_that(eddy_pg.Retry(timedelta(minutes=1)).after, equal_to(60.0))
    assert_that(eddy_pg.Retry(-5).after, equal_to(0.0))


def test_new_job_args_match_go_job_format() -> None:
    plain = _river.NewJob("apps", "42")
    gone = _river.NewJob("apps", '"x"', gone={"id": "x", "name": "web"})
    assert_that(plain.args(), equal_to('{"kind":"apps","id":42}'))
    assert_that(gone.args(), equal_to('{"kind":"apps","id":"x","gone":{"id":"x","name":"web"}}'))


@pytest.mark.parametrize(("errors", "base"), [(0, 1.0), (1, 16.0), (2, 81.0)])
def test_retry_delay_follows_rivers_backoff(errors: int, base: float) -> None:
    assert_that(_river.retry_delay(errors), close_to(base, base * 0.1))


class _Row(BaseModel):
    id: int
    phase: Annotated[str, eddy_pg.Status] = ""


def test_table_bad_mapping_raises() -> None:
    class StatusKey(BaseModel):
        id: Annotated[int, eddy_pg.Status] = 0

    assert_that(calling(eddy_pg.Table).with_args(_Row, ""), raises(ValueError))
    assert_that(calling(eddy_pg.Table).with_args(_Row, "t", key="uid"), raises(TypeError))
    assert_that(calling(eddy_pg.Table).with_args(StatusKey, "t"), raises(TypeError))
    assert_that(calling(eddy_pg.Table).with_args(_Row, "t", priority=9), raises(ValueError))


def test_table_of_names_kind_and_key() -> None:
    table = eddy_pg.Table(_Row, "billing.rows", kind="row", max_workers=2)
    ref = table.of(7)
    assert_that(str(ref), equal_to("row/7"))
    assert_that(ref.deleted, is_(False))
    assert_that(queue_for("eddy", table.kind, table.settings), equal_to("eddy-row"))


async def test_table_execute_with_returning_raises_value_error() -> None:
    table = eddy_pg.Table(_Row, "rows")
    with pytest.raises(ValueError, match="RETURNING"):
        await table.execute(None, "UPDATE rows SET phase = '' RETURNING id")  # type: ignore[arg-type]


def test_controller_registration_misuse_raises() -> None:
    db = eddy_pg.DB(None)  # type: ignore[arg-type]
    table = eddy_pg.Table(_Row, "rows")
    kind = eddy_pg.Kind("rows", int)

    async def f(_: object) -> None: ...

    ctl = eddy_pg.Controller(db)
    ctl.reconcile(table)(f)
    ctl.teardown(table)(f)
    assert_that(calling(ctl.reconcile(table)).with_args(f), raises(ValueError))
    assert_that(calling(ctl.teardown(table)).with_args(f), raises(ValueError))
    assert_that(calling(ctl.handle(kind)).with_args(f), raises(ValueError))

    other = eddy_pg.Controller(db)
    other.handle(kind)(f)
    assert_that(calling(other.handle(kind)).with_args(f), raises(ValueError))
    assert_that(calling(other.reconcile(table)).with_args(f), raises(ValueError))
    assert_that(calling(other.handle).with_args(kind, resync=5), raises(ValueError))

    assert_that(calling(eddy_pg.Controller).with_args(db, workers=0), raises(ValueError))
    assert_that(calling(eddy_pg.Controller).with_args(db, resync=-1), raises(ValueError))
    assert_that(calling(eddy_pg.DB).with_args(None, queue=""), raises(ValueError))


async def test_controller_run_with_nothing_registered_raises() -> None:
    with pytest.raises(RuntimeError, match="nothing to reconcile"):
        await eddy_pg.Controller(eddy_pg.DB(None)).run()  # type: ignore[arg-type]


def test_attempt_outside_a_reconcile_is_zero() -> None:
    assert_that(eddy_pg.attempt(), equal_to(0))


class _Note(BaseModel):
    """A task's payload in these tests; mirrors the note struct in tests/support/gohelper."""

    n: int
    text: str = ""


@pytest.mark.parametrize(
    "kwargs",
    [
        {"name": ""},
        {"attempts": 0},
        {"backoff": (0, 1)},
        {"backoff": (60, 1)},
        {"backoff": (timedelta(0), timedelta(seconds=1))},
        {"priority": 5},
        {"max_workers": 0},
    ],
)
def test_task_declaration_that_cannot_work_raises_value_error(kwargs: dict[str, Any]) -> None:
    args: dict[str, Any] = {"name": "note"} | kwargs
    name = args.pop("name")
    assert_that(calling(eddy_pg.Task).with_args(name, _Note, **args), raises(ValueError))


def test_task_backoff_accepts_seconds_and_timedelta() -> None:
    task = eddy_pg.Task("note", _Note, attempts=3, backoff=(timedelta(seconds=5), 300))
    assert_that(task.name, equal_to("note"))
    assert_that(task.attempts, equal_to(3))
    assert_that(task.backoff, equal_to((5.0, 300.0)))
    assert_that(eddy_pg.Task("note", _Note).attempts, is_(none()))
    assert_that(eddy_pg.Task("note", _Note).backoff, is_(none()))


def test_task_job_args_match_go_job_format() -> None:
    task = eddy_pg.Task("note", _Note)
    job = task.job(_Note(n=1, text="hé"))
    assert_that(job.args(), equal_to('{"task":"note","payload":{"n":1,"text":"hé"}}'))
    assert_that(task.decode({"n": 2}), equal_to(_Note(n=2)))


def test_task_job_with_defaults_uses_base_queue_and_rivers_defaults() -> None:
    job = eddy_pg.Task("note", _Note).job(_Note(n=1))
    assert_that((job.queue("eddy"), job.priority, job.max_attempts), equal_to(("eddy", 1, 25)))


# The Go library puts task "Own Task" with MaxWorkers in eddy-task-own_task.
@pytest.mark.parametrize(
    ("name", "base", "expected"),
    [("Own Task", "eddy", "eddy-task-own_task"), ("mail", "jobs", "jobs-task-mail")],
)
def test_task_with_max_workers_gets_a_queue_named_as_in_go(
    name: str, base: str, expected: str
) -> None:
    job = eddy_pg.Task(name, _Note, max_workers=2, priority=3, attempts=5).job(_Note(n=1))
    assert_that((job.queue(base), job.priority, job.max_attempts), equal_to((expected, 3, 5)))


# The waits Go's BackoffAfter gives for the same arguments.
@pytest.mark.parametrize(
    ("first", "longest", "attempt", "expected"),
    [
        (3600, 10800, 1, 3600),
        (3600, 10800, 2, 7200),
        (3600, 10800, 3, 10800),
        (3600, 10800, 50, 10800),
        (5, 300, 0, 5),
        (5, 300, 4, 40),
    ],
)
def test_backoff_after_doubles_from_first_up_to_longest(
    first: float, longest: float, attempt: int, expected: float
) -> None:
    assert_that(eddy_pg.backoff_after(first, longest, attempt), equal_to(expected))


def test_controller_perform_misuse_raises() -> None:
    db = eddy_pg.DB(None)  # type: ignore[arg-type]
    notes = eddy_pg.Task("note", _Note)

    async def f(_: _Note) -> None: ...

    ctl = eddy_pg.Controller(db)
    ctl.perform(notes)(f)
    assert_that(calling(ctl.perform(notes)).with_args(f), raises(ValueError))
    assert_that(calling(eddy_pg.Controller(db).perform(notes)).with_args(None), raises(ValueError))
