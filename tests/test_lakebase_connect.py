"""A Lakebase connect is made again while the compute is still starting, and nothing else is.

On 2026-12-09 a Round 3 arm in the AWS release bar was refused with "Lakebase data-plane
connection was refused": its one connect gave up while the compute was still starting. These
drive `server/lakebase_connect.py` on a clock that moves only when an attempt or a pause moves
it, with every pause recorded instead of slept. Each round's call site has its own tests beside
that round's other tests.
"""

from __future__ import annotations

import asyncio
import logging
import time

import psycopg
import pytest

from server.lakebase_connect import (
    LAKEBASE_CONNECT_PATIENCE_SECONDS,
    LAKEBASE_CONNECT_PAUSE_SECONDS,
    connect_through_wake,
    failure_token,
    server_not_ready,
)
from server.safe_change_live import DataPlaneConnectionRefusedError

#: What the connect returns when it succeeds.
CONNECTION = object()
#: A login refusal as psycopg spells it, with the host, an address and the role in its words.
HOST = "lakebase-host.database.example.com"
ADDRESS = "203.0.113.7"
ROLE = "anti_demo_app"
WORDS = (
    f'connection to server at "{HOST}" ({ADDRESS}), port 5432 failed: FATAL:  '
    f'the database system is starting up for user "{ROLE}"'
)


class Clock:
    """Monotonic seconds that move only when an attempt or a pause moves them."""

    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now


class Pauses:
    """The connect's sleep, recorded and added to the clock instead of slept."""

    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self.seconds: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.seconds.append(seconds)
        self.clock.now += seconds


class HeldPause(Pauses):
    """A pause that lasts until it is cancelled, and says when it has begun."""

    def __init__(self, clock: Clock) -> None:
        super().__init__(clock)
        self.begun = asyncio.Event()

    async def __call__(self, seconds: float) -> None:
        self.seconds.append(seconds)
        self.begun.set()
        await asyncio.Event().wait()


class Connect:
    """Scripted attempts: an exception step is raised, anything else returned, and the last step
    repeats. Each attempt takes the next of ``seconds`` on the clock (the last repeats), as an
    attempt that runs out its own connect timeout does."""

    def __init__(self, clock: Clock, *steps: object, seconds: tuple[float, ...] = (0.0,)) -> None:
        self.clock = clock
        self.steps = list(steps)
        self.durations = list(seconds)
        self.calls = 0

    async def __call__(self) -> object:
        self.calls += 1
        self.clock.now += self.durations.pop(0) if len(self.durations) > 1 else self.durations[0]
        step = self.steps.pop(0) if len(self.steps) > 1 else self.steps[0]
        if isinstance(step, BaseException):
            raise step
        return step


def waited_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.name == "server.lakebase_connect"]


def waited(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The module's log lines, each of which must be a WARNING."""

    records = waited_records(caplog)
    assert all(record.levelno == logging.WARNING for record in records), records
    return [record.getMessage() for record in records]


@pytest.fixture(autouse=True)
def _warnings(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger="server.lakebase_connect")


def through(connect: Connect, pauses: Pauses, *, round_number: int = 3, **options):
    return connect_through_wake(
        connect, round_number=round_number, clock=connect.clock, sleep=pauses, **options
    )


def wrapped(sqlstate: str | None, cause: BaseException) -> DataPlaneConnectionRefusedError:
    """Round 2's refusal wrapper, as `_fresh_tls_connection` raises it."""

    try:
        raise DataPlaneConnectionRefusedError("Lakebase", sqlstate) from cause
    except DataPlaneConnectionRefusedError as error:
        return error


@pytest.mark.parametrize(
    ("sqlstate", "not_ready"),
    [
        (None, True),
        ("08000", True),
        ("08001", True),
        ("08006", True),
        ("57P03", True),
        ("28P01", False),
        ("28000", False),
        ("42501", False),
        ("3D000", False),
        ("53300", False),
        ("57P01", False),
    ],
)
def test_not_ready_is_the_rule_the_competitors_connects_use(sqlstate, not_ready) -> None:
    assert server_not_ready(sqlstate) is not_ready


@pytest.mark.parametrize(
    ("failure", "last"),
    [
        (psycopg.OperationalError("connection is bad"), "OperationalError"),
        (psycopg.errors.ConnectionTimeout("connection timeout expired"), "ConnectionTimeout"),
        (psycopg.errors.ConnectionFailure("server closed the connection"), "08006"),
        (psycopg.errors.CannotConnectNow("the database system is starting up"), "57P03"),
        (OSError("Network is unreachable"), "OSError"),
        (ConnectionRefusedError("Connect call failed"), "ConnectionRefusedError"),
        (TimeoutError(), "TimeoutError"),
    ],
    ids=lambda value: value if isinstance(value, str) else type(value).__name__,
)
async def test_a_connect_the_server_is_not_ready_for_is_made_again(
    caplog, failure, last
) -> None:
    clock = Clock()
    pauses = Pauses(clock)
    connect = Connect(clock, failure, CONNECTION, seconds=(2.0,))

    assert await through(connect, pauses) is CONNECTION

    assert connect.calls == 2
    assert pauses.seconds == [LAKEBASE_CONNECT_PAUSE_SECONDS] == [0.5]
    assert waited(caplog) == [
        f"lakebase_connect_waited round=3 attempts=2 seconds=4.5 last={last} outcome=connected"
    ]


async def test_a_connect_that_answers_at_once_says_nothing(caplog) -> None:
    clock = Clock()
    pauses = Pauses(clock)
    connect = Connect(clock, CONNECTION)

    assert await through(connect, pauses) is CONNECTION

    assert (connect.calls, pauses.seconds, waited(caplog)) == (1, [], [])


def refused_with(sqlstate: str, message: str) -> psycopg.OperationalError:
    """A refused login that carries its SQLSTATE, as the rule reads one."""

    error = psycopg.OperationalError(message)
    error.sqlstate = sqlstate
    return error


@pytest.mark.parametrize(
    ("refusal", "last"),
    [
        (psycopg.errors.InvalidPassword("password authentication failed"), "28P01"),
        (psycopg.errors.InvalidAuthorizationSpecification("no such role"), "28000"),
        (refused_with("42501", "permission denied for database"), "42501"),
        (psycopg.errors.TooManyConnections("too many connections"), "53300"),
        (psycopg.errors.AdminShutdown("terminating connection"), "57P01"),
        (psycopg.errors.InsufficientPrivilege("permission denied"), "42501"),
        (psycopg.ProgrammingError("invalid connection option"), "ProgrammingError"),
        (ValueError("not a connect failure"), "ValueError"),
    ],
    ids=lambda value: value if isinstance(value, str) else type(value).__name__,
)
async def test_any_other_answer_is_raised_at_once(caplog, refusal, last) -> None:
    clock = Clock()
    pauses = Pauses(clock)
    first = Connect(clock, refusal)

    with pytest.raises(type(refusal)) as raised:
        await through(first, pauses)

    assert raised.value is refusal
    assert (first.calls, pauses.seconds, waited(caplog)) == (1, [], [])

    # Once the connect has waited, such an answer still ends it at once, and says so.
    then = Connect(clock, psycopg.errors.CannotConnectNow("starting up"), refusal)

    with pytest.raises(type(refusal)) as raised:
        await through(then, pauses)

    assert raised.value is refusal
    assert (then.calls, pauses.seconds) == (2, [0.5])
    assert waited(caplog) == [
        f"lakebase_connect_waited round=3 attempts=2 seconds=0.5 last={last} outcome=gave_up"
    ]


async def test_past_the_patience_the_last_failure_is_raised(caplog) -> None:
    """Every attempt runs out its 30 s timeout: past 120 s from the first, the connect ends."""

    clock = Clock()
    pauses = Pauses(clock)
    failures = [psycopg.errors.ConnectionTimeout(f"timeout expired {n}") for n in range(10)]
    connect = Connect(clock, *failures, seconds=(30.0,))

    with pytest.raises(psycopg.errors.ConnectionTimeout) as raised:
        await through(connect, pauses, round_number=4)

    assert LAKEBASE_CONNECT_PATIENCE_SECONDS == 120.0
    # Failed at 30, 60.5 and 91 s, each time inside the patience; the fourth, at 121.5 s, is not.
    assert raised.value is failures[3]
    assert (connect.calls, pauses.seconds) == (4, [0.5] * 3)
    assert waited(caplog) == [
        "lakebase_connect_waited round=4 attempts=4 seconds=121.5 last=ConnectionTimeout "
        "outcome=gave_up"
    ]


async def test_the_bound_is_checked_after_each_failure_so_the_last_attempt_runs_out(
    caplog,
) -> None:
    """An attempt begun before the bound is checked again keeps its whole connect timeout."""

    clock = Clock()
    pauses = Pauses(clock)
    connect = Connect(
        clock,
        psycopg.errors.CannotConnectNow("starting up"),
        psycopg.errors.ConnectionTimeout("timeout expired"),
        CONNECTION,
        seconds=(119.9, 30.0),
    )

    with pytest.raises(psycopg.errors.ConnectionTimeout):
        await through(connect, pauses)

    assert (connect.calls, pauses.seconds) == (2, [0.5])
    assert waited(caplog) == [
        "lakebase_connect_waited round=3 attempts=2 seconds=150.4 last=ConnectionTimeout "
        "outcome=gave_up"
    ]


async def test_past_the_patience_the_callers_error_is_raised_from_the_last_failure(
    caplog,
) -> None:
    clock = Clock()
    pauses = Pauses(clock)
    failures = [psycopg.OperationalError(f"connection is bad {n}") for n in range(10)]
    connect = Connect(clock, *failures, seconds=(30.0,))

    def unreachable() -> RuntimeError:
        return RuntimeError("Lakebase data-plane endpoint did not become reachable")

    with pytest.raises(RuntimeError, match="did not become reachable") as raised:
        await through(connect, pauses, unreachable=unreachable)

    assert raised.value.__cause__ is failures[3]
    assert waited(caplog) == [
        "lakebase_connect_waited round=3 attempts=4 seconds=121.5 last=OperationalError "
        "outcome=gave_up"
    ]


@pytest.mark.parametrize(
    "failure",
    [
        psycopg.errors.CannotConnectNow(WORDS),
        wrapped(None, psycopg.errors.ConnectionTimeout(WORDS)),
        wrapped("57P03", psycopg.errors.CannotConnectNow(WORDS)),
    ],
    ids=["bare", "wrapped-timeout", "wrapped-57P03"],
)
async def test_the_line_names_no_host_address_role_or_words(caplog, failure) -> None:
    clock = Clock()
    pauses = Pauses(clock)

    await through(
        Connect(clock, failure, CONNECTION),
        pauses,
        round_number=2,
        refusals=(psycopg.OperationalError, DataPlaneConnectionRefusedError),
    )

    [line] = waited(caplog)
    last = "ConnectionTimeout" if failure.sqlstate is None else "57P03"
    assert line == (
        f"lakebase_connect_waited round=2 attempts=2 seconds=0.5 last={last} outcome=connected"
    )
    for leak in (HOST, ADDRESS, ROLE, "FATAL", "starting up", "port 5432"):
        assert leak not in line
    # No traceback rides on the record either: a handler that prints one would print the words.
    assert all(record.exc_info is None for record in waited_records(caplog))
    # The failure really did carry all of them, so the line is what kept them out.
    carried = str(failure) + str(failure.__cause__ or "")
    assert HOST in carried and ADDRESS in carried and ROLE in carried


def test_a_failure_is_named_by_its_sqlstate_or_else_its_class() -> None:
    timed_out = wrapped(None, psycopg.errors.ConnectionTimeout(WORDS))

    assert failure_token(psycopg.errors.InvalidPassword(WORDS)) == "28P01"
    assert failure_token(wrapped("08006", psycopg.errors.ConnectionFailure(WORDS))) == "08006"
    assert failure_token(timed_out) == "ConnectionTimeout"
    assert failure_token(OSError(WORDS)) == "OSError"
    assert failure_token(asyncio.CancelledError()) == "CancelledError"


async def test_a_cancel_in_the_pause_ends_the_connect_and_makes_no_further_attempt(
    caplog,
) -> None:
    clock = Clock()
    pause = HeldPause(clock)
    connect = Connect(clock, psycopg.errors.CannotConnectNow("starting up"), CONNECTION)
    connecting = asyncio.create_task(through(connect, pause))
    begun = asyncio.create_task(pause.begun.wait())
    try:
        done, _ = await asyncio.wait(
            {connecting, begun}, timeout=5, return_when=asyncio.FIRST_COMPLETED
        )
        if connecting in done:
            # It connected or failed without pausing; awaiting it shows which.
            await connecting
        assert begun in done, "the connect never paused"

        connecting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await connecting
    finally:
        begun.cancel()
        connecting.cancel()

    assert connect.calls == 1
    assert pause.seconds == [0.5]
    assert waited(caplog) == [
        "lakebase_connect_waited round=3 attempts=1 seconds=0.0 last=CancelledError "
        "outcome=gave_up"
    ]


async def test_a_cancel_during_an_attempt_passes_straight_through(caplog) -> None:
    clock = Clock()
    pauses = Pauses(clock)
    entered = asyncio.Event()

    async def held() -> object:
        entered.set()
        await asyncio.Event().wait()
        return CONNECTION

    connecting = asyncio.create_task(
        connect_through_wake(held, round_number=3, clock=clock, sleep=pauses)
    )
    await asyncio.wait_for(entered.wait(), timeout=5)
    connecting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await connecting

    assert pauses.seconds == []
    # Cancelled in its first attempt, the connect never waited, so it says nothing.
    assert waited(caplog) == []


async def test_a_bound_that_lands_in_the_pause_ends_the_connect_at_once(caplog) -> None:
    """A lane's bound, or a towel's cancellation, on the real sleep: the clock never reaches the
    patience, so only the bound can end this connect, and it does inside the first pause."""

    calls: list[float] = []

    async def never_ready() -> object:
        calls.append(time.monotonic())
        raise psycopg.errors.ConnectionTimeout("timeout expired")

    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await connect_through_wake(
                never_ready, round_number=2, clock=lambda: 0.0, sleep=asyncio.sleep
            )

    # One attempt: the bound's deadline came first, so the pause after it never ran out.
    assert len(calls) == 1
    assert waited(caplog) == [
        "lakebase_connect_waited round=2 attempts=1 seconds=0.0 last=CancelledError "
        "outcome=gave_up"
    ]
