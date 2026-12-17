"""A source check whose connection the database cuts as it pauses or suspends is made again.

On 2026-12-05 a Round 3 arm reached the AWS release bar's Aurora 4 s into its automatic pause,
which took 11 s: Aurora accepted the connection, then cut it with 57P01 ("terminating connection
due to administrator command") as the pause completed, and the arm failed. Lakebase does the same
to a connection that lands as its compute shuts down, a minute after its last query. Rounds 2 and
3 check their sources at the arm and again at the bell, before any clock starts, so a check the
database cuts is made again from its start on a new connection: three tries at most.

This file holds the shared reading of a cut and Round 2's checks; Round 3's are in
`test_recovery_source_cut.py`.
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from types import SimpleNamespace
from unittest.mock import AsyncMock

import psycopg
import pytest

from server.models import CompetitorId
from server.recovery import RecoveryNotArmedError
from server.safe_change import (
    LANE_READY_PREFIX,
    SOURCE_CHECK_TRIES,
    SafeChangeNotArmedError,
    SafeChangePhase,
    SafeChangeProvider,
    check_source,
    connection_cut,
)
from server.safe_change_live import DataPlaneConnectionRefusedError, PsycopgSafeChangeConnection
from tests.test_safe_change import FakeConnection, make_engine

LANES = ("lakebase", "competitor")
#: What each lane says as its check is made again: the competitor here is Aurora, named as its
#: other arming lines name it; Lakebase's line is the one every other database says.
CUT_LINE = {
    "lakebase": "The database closed the connection · connecting again",
    "competitor": "Aurora closed the connection as it paused · connecting again",
}


def admin_shutdown() -> psycopg.OperationalError:
    return psycopg.errors.AdminShutdown("terminating connection due to administrator command")


@dataclass
class Cut:
    """Where the database cuts one source connection, and with what.

    `error=None` cuts nothing: with `hold`, the connection waits there, which is how a test
    cancels a check part way through. `gone` makes the connection read closed and broken, as
    psycopg's does once the server has gone away. `landed` is for a COMMIT the server applied
    before it cut the connection.
    """

    point: str
    nth: int = 1
    error: Callable[[], BaseException] | None = admin_shutdown
    gone: bool = False
    landed: bool = False
    hold: asyncio.Event | None = None
    reached: asyncio.Event = field(default_factory=asyncio.Event)


async def meet(connection, point: str) -> None:
    """Count `point` on `connection`, and cut it there if its cut is for this call."""

    connection.seen[point] += 1
    cut = connection.cut
    if cut is None or (cut.point, cut.nth) != (point, connection.seen[point]):
        return
    cut.reached.set()
    if cut.hold is not None:
        await cut.hold.wait()
    if cut.error is None:
        return
    if cut.gone:
        connection.closed = True
        connection.broken = True
    raise cut.error()


def cut_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == "server.safe_change"
        and record.levelno == logging.WARNING
        and record.getMessage().startswith("source_connection_cut")
    ]


# ---------------------------------------------------------------------------
# What counts as a cut.
# ---------------------------------------------------------------------------


def _state(*, closed: bool = False, broken: bool = False) -> SimpleNamespace:
    return SimpleNamespace(closed=closed, broken=broken)


async def test_a_socket_lost_during_cancellation_must_not_restart_the_check() -> None:
    entered = asyncio.Event()
    connection = SimpleNamespace(broken=False, close=AsyncMock())
    connect = AsyncMock(return_value=connection)
    say = AsyncMock()

    async def check(source):
        if source.broken:
            pytest.fail("retried a cancelled source check")
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            source.broken = True
            raise psycopg.OperationalError("connection closed during cancellation") from None

    task = asyncio.create_task(check_source(
        connect, check, say=say, provider=SafeChangeProvider.LAKEBASE,
        round_number=2, lane="lakebase", stage="arm",
    ))
    await asyncio.wait_for(entered.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    connect.assert_awaited_once()
    connection.close.assert_awaited_once()
    say.assert_not_awaited()


@pytest.mark.parametrize(
    ("error", "connection", "cut"),
    [
        pytest.param(admin_shutdown(), _state(), "57P01", id="admin-shutdown"),
        pytest.param(psycopg.errors.CrashShutdown("crash"), _state(), "57P02", id="crash"),
        pytest.param(psycopg.errors.CannotConnectNow("starting"), _state(), "57P03", id="start-up"),
        pytest.param(psycopg.errors.ConnectionFailure("lost"), _state(), "08006", id="class-08"),
        pytest.param(
            psycopg.errors.lookup("08003")("gone"), _state(), "08003", id="class-08-no-connection"
        ),
        pytest.param(
            psycopg.OperationalError("consuming input failed: server closed the connection"),
            _state(closed=True, broken=True),
            "OperationalError",
            id="no-sqlstate-broken",
        ),
        pytest.param(
            psycopg.OperationalError("the connection is closed"),
            _state(closed=True),
            "OperationalError",
            id="no-sqlstate-closed",
        ),
        pytest.param(
            psycopg.InterfaceError("the connection is lost"),
            _state(closed=True),
            "InterfaceError",
            id="interface-error-closed",
        ),
        pytest.param(
            psycopg.InterfaceError("the connection is lost"),
            _state(broken=True),
            "InterfaceError",
            id="interface-error-broken",
        ),
        pytest.param(
            psycopg.OperationalError("something client side"), _state(), None,
            id="no-sqlstate-still-open",
        ),
        pytest.param(
            psycopg.InterfaceError("the cursor is closed"), _state(), None,
            id="interface-error-still-open",
        ),
        pytest.param(
            psycopg.OperationalError("the connection is closed"), object(), None,
            id="no-sqlstate-connection-says-nothing",
        ),
        pytest.param(
            psycopg.errors.QueryCanceled("statement timeout"),
            _state(closed=True, broken=True),
            None,
            id="another-sqlstate-even-broken",
        ),
        pytest.param(psycopg.errors.UniqueViolation("duplicate"), _state(), None, id="23505"),
        pytest.param(psycopg.errors.InvalidPassword("refused"), _state(), None, id="28P01"),
        pytest.param(psycopg.errors.InsufficientPrivilege("denied"), _state(), None, id="42501"),
        pytest.param(psycopg.errors.TooManyConnections("full"), _state(), None, id="53300"),
        pytest.param(
            DataPlaneConnectionRefusedError("Aurora Serverless v2", "57P03"),
            _state(),
            None,
            id="a-refused-connect-is-not-a-cut",
        ),
        pytest.param(
            SafeChangeNotArmedError("The source changed"), _state(broken=True), None,
            id="round-2-refusal",
        ),
        pytest.param(
            RecoveryNotArmedError("The row changed"), _state(broken=True), None,
            id="round-3-refusal",
        ),
        pytest.param(RuntimeError("other"), _state(broken=True), None, id="not-postgres"),
        pytest.param(TimeoutError(), _state(broken=True), None, id="timeout"),
        pytest.param(asyncio.CancelledError(), _state(broken=True), None, id="cancelled"),
    ],
)
def test_a_cut_is_the_server_going_away_under_an_open_connection(error, connection, cut) -> None:
    assert connection_cut(error, connection) == cut


def test_the_live_connection_reads_psycopg_closed_and_broken() -> None:
    raw = SimpleNamespace(closed=False, broken=False)
    connection = PsycopgSafeChangeConnection(raw)

    assert (connection.closed, connection.broken) == (False, False)
    raw.closed = True
    assert (connection.closed, connection.broken) == (True, False)
    raw.broken = True
    assert (connection.closed, connection.broken) == (True, True)
    assert (PsycopgSafeChangeConnection(object()).closed,
            PsycopgSafeChangeConnection(object()).broken) == (False, False)


# ---------------------------------------------------------------------------
# Round 2's fakes: the neighbors' source connection, which the database can cut.
# ---------------------------------------------------------------------------


class CutConnection(FakeConnection):
    """`FakeConnection` from `test_safe_change`, which its database can cut at one query."""

    def __init__(self, database, contract, cut: Cut | None, ordinal: int, log: list) -> None:
        super().__init__(database, contract)
        self.cut = cut
        self.ordinal = ordinal
        self.log = log
        self.broken = False
        self.close_calls = 0
        self.seen: Counter[str] = Counter()

    async def fetch_one(self, statement, parameters=()):
        point = {
            self.contract.baseline_sql: "baseline",
            self.contract.column_sql: "column",
        }.get(statement, "other")
        await meet(self, point)
        return await super().fetch_one(statement, parameters)

    async def close(self) -> None:
        self.close_calls += 1
        self.log.append(("close", self.ordinal))
        await super().close()


def cut_sources(adapter, *plan: Cut | BaseException | None) -> list[tuple[str, int]]:
    """The adapter's next source connections, in order: cut as each `Cut` says, refused at
    connect by an exception, or left alone. Any after `plan` are left alone. Returns the log of
    connects and closes."""

    queue = list(plan)
    log: list[tuple[str, int]] = []

    async def connect_source(_plan):
        step = queue.pop(0) if queue else None
        ordinal = sum(1 for kind, _ in log if kind == "connect") + 1
        log.append(("connect", ordinal))
        if isinstance(step, BaseException):
            raise step
        connection = CutConnection(adapter.source, adapter.contract, step, ordinal, log)
        adapter.source_connections.append(connection)
        return connection

    adapter.connect_source = connect_source
    return log


def count_preflights(adapter) -> list[str]:
    calls: list[str] = []
    original = adapter.preflight

    async def preflight(plan):
        calls.append(plan.lane_id)
        return await original(plan)

    adapter.preflight = preflight
    return calls


def lane_adapter(lane: str, lakebase, aurora):
    return lakebase if lane == "lakebase" else aurora


def lines_for(progress, lane: str) -> list[tuple[SafeChangePhase, str]]:
    return [(event.phase, event.status) for event in progress if event.lane_id == lane]


def still_open(log: list[tuple[str, int]]) -> list[int]:
    closed = {ordinal for kind, ordinal in log if kind == "close"}
    return [ordinal for kind, ordinal in log if kind == "connect" and ordinal not in closed]


# ---------------------------------------------------------------------------
# Round 2's arm.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("lane", LANES)
@pytest.mark.parametrize("point", ["baseline", "column"])
async def test_an_arm_check_the_database_cuts_is_made_again_on_a_new_connection(
    lane: str, point: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _ = make_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    log = cut_sources(adapter, Cut(point))
    preflights = count_preflights(adapter)
    progress = []

    async def capture(event) -> None:
        progress.append(event)

    arm = await engine.arm(CompetitorId.AURORA_SERVERLESS_V2, capture)

    assert set(arm.lanes) == {"lakebase", "competitor"}
    # The cut connection is closed before the next is made, and the new one when its check ends.
    assert log == [("connect", 1), ("close", 1), ("connect", 2), ("close", 2)]
    assert [connection.close_calls for connection in adapter.source_connections] == [1, 1]
    # The control-plane preflight is not made again: a cut connection does not undo it.
    assert preflights == [lane]
    lines = lines_for(progress, lane)
    assert lines.count((SafeChangePhase.PREFLIGHT, CUT_LINE[lane])) == 1
    assert lines[-1][1].startswith(LANE_READY_PREFIX)
    other = "competitor" if lane == "lakebase" else "lakebase"
    assert not any("closed the connection" in status for _, status in lines_for(progress, other))
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=2 lane={lane} stage=arm tries=2 last=57P01 outcome=recovered"
    ]


@pytest.mark.parametrize("lane", LANES)
async def test_an_arm_check_cut_three_times_fails_with_the_last_cut(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _ = make_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    log = cut_sources(adapter, Cut("baseline"), Cut("column"), Cut("baseline"))
    progress = []

    async def capture(event) -> None:
        progress.append(event)

    with pytest.raises(SafeChangeNotArmedError) as raised:
        await engine.arm(CompetitorId.AURORA_SERVERLESS_V2, capture)

    assert str(raised.value) == (
        f"{adapter.name}: terminating connection due to administrator command"
    )
    assert SOURCE_CHECK_TRIES == 3
    assert log == [
        ("connect", 1), ("close", 1), ("connect", 2), ("close", 2), ("connect", 3), ("close", 3)
    ]
    # Said before each try that was made again, and not after the last.
    assert lines_for(progress, lane).count((SafeChangePhase.PREFLIGHT, CUT_LINE[lane])) == 2
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=2 lane={lane} stage=arm tries=3 last=57P01 outcome=gave_up"
    ]


@pytest.mark.parametrize("lane", LANES)
@pytest.mark.parametrize(
    ("cut", "last"),
    [
        pytest.param(
            {"point": "baseline", "error": lambda: psycopg.errors.CrashShutdown("crash")},
            "57P02",
            id="57P02",
        ),
        pytest.param(
            {"point": "baseline", "error": lambda: psycopg.errors.CannotConnectNow("starting")},
            "57P03",
            id="57P03",
        ),
        pytest.param(
            {"point": "column", "error": lambda: psycopg.errors.ConnectionFailure("lost")},
            "08006",
            id="class-08",
        ),
        pytest.param(
            {
                "point": "baseline",
                "error": lambda: psycopg.InterfaceError("the connection is lost"),
                "gone": True,
            },
            "InterfaceError",
            id="interface-error-on-a-closed-connection",
        ),
        pytest.param(
            {
                "point": "column",
                "error": lambda: psycopg.OperationalError(
                    "server closed the connection unexpectedly"
                ),
                "gone": True,
            },
            "OperationalError",
            id="no-sqlstate-on-a-closed-connection",
        ),
    ],
)
async def test_every_reading_of_a_cut_is_made_again(
    lane: str, cut: dict, last: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _ = make_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    log = cut_sources(adapter, Cut(**cut))

    await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)

    assert log == [("connect", 1), ("close", 1), ("connect", 2), ("close", 2)]
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=2 lane={lane} stage=arm tries=2 last={last} "
        "outcome=recovered"
    ]


@pytest.mark.parametrize("lane", LANES)
@pytest.mark.parametrize(
    ("cut", "message"),
    [
        pytest.param(
            {
                "point": "baseline",
                "error": lambda: psycopg.errors.QueryCanceled("statement timeout"),
                "gone": True,
            },
            "statement timeout",
            id="another-sqlstate",
        ),
        pytest.param(
            {"point": "baseline", "error": lambda: psycopg.errors.InsufficientPrivilege("denied")},
            "denied",
            id="a-grant",
        ),
        pytest.param(
            {"point": "column", "error": lambda: psycopg.OperationalError("client side")},
            "client side",
            id="no-sqlstate-on-an-open-connection",
        ),
    ],
)
async def test_an_arm_check_that_fails_any_other_way_fails_at_once(
    lane: str, cut: dict, message: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _ = make_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    log = cut_sources(adapter, Cut(**cut))
    progress = []

    async def capture(event) -> None:
        progress.append(event)

    with pytest.raises(SafeChangeNotArmedError) as raised:
        await engine.arm(CompetitorId.AURORA_SERVERLESS_V2, capture)

    assert str(raised.value) == f"{adapter.name}: {message}"
    assert log == [("connect", 1), ("close", 1)]
    assert not any("closed the connection" in event.status for event in progress)
    assert cut_warnings(caplog) == []


@pytest.mark.parametrize("lane", LANES)
async def test_a_refused_connect_and_a_wrong_source_fail_at_once(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _ = make_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    log = cut_sources(adapter, DataPlaneConnectionRefusedError(adapter.name, "28P01"))

    with pytest.raises(SafeChangeNotArmedError) as refused:
        await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)

    assert str(refused.value) == f"{adapter.name}: {adapter.name} data-plane connection was refused"
    assert log == [("connect", 1)]

    engine, lakebase, aurora, _ = make_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    adapter.source.baseline_email = "someone-else@example.com"
    log = cut_sources(adapter)

    with pytest.raises(SafeChangeNotArmedError) as wrong:
        await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)

    assert str(wrong.value) == (
        f"{adapter.name}: The source baseline row does not match the contract"
    )
    assert log == [("connect", 1), ("close", 1)]
    assert cut_warnings(caplog) == []


@pytest.mark.parametrize("lane", LANES)
async def test_a_connect_refused_after_a_cut_fails_with_that_refusal(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _ = make_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    log = cut_sources(
        adapter, Cut("baseline"), DataPlaneConnectionRefusedError(adapter.name, "28P01")
    )

    with pytest.raises(SafeChangeNotArmedError) as raised:
        await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)

    assert str(raised.value) == f"{adapter.name}: {adapter.name} data-plane connection was refused"
    assert log == [("connect", 1), ("close", 1), ("connect", 2)]
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=2 lane={lane} stage=arm tries=2 last=28P01 outcome=gave_up"
    ]


@pytest.mark.parametrize("lane", LANES)
async def test_an_arm_cancelled_while_its_check_is_made_again_closes_it_and_stops(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _ = make_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    held = Cut("baseline", error=None, hold=asyncio.Event())
    log = cut_sources(adapter, Cut("baseline"), held)

    arming = asyncio.create_task(engine.arm(CompetitorId.AURORA_SERVERLESS_V2))
    await asyncio.wait_for(held.reached.wait(), timeout=1)
    arming.cancel()

    with pytest.raises(asyncio.CancelledError):
        await arming
    assert log == [("connect", 1), ("close", 1), ("connect", 2), ("close", 2)]
    for other in (lakebase, aurora):
        assert all(connection.closed for connection in other.source_connections)
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=2 lane={lane} stage=arm tries=2 last=CancelledError "
        "outcome=gave_up"
    ]


@pytest.mark.parametrize("lane", LANES)
async def test_a_check_made_again_stays_inside_the_preflight_bound(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _ = make_engine()
    # 180 s live; short here, so the held second try outlasts it.
    engine.preflight_timeout_seconds = 0.05
    adapter = lane_adapter(lane, lakebase, aurora)
    held = Cut("baseline", error=None, hold=asyncio.Event())
    log = cut_sources(adapter, Cut("baseline"), held)
    preflights = count_preflights(adapter)

    with pytest.raises(SafeChangeNotArmedError) as raised:
        await asyncio.wait_for(engine.arm(CompetitorId.AURORA_SERVERLESS_V2), timeout=5)

    assert str(raised.value) == f"{adapter.name}: Preflight exceeded 0 seconds"
    assert held.reached.is_set()
    assert log == [("connect", 1), ("close", 1), ("connect", 2), ("close", 2)]
    assert preflights == [lane]
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=2 lane={lane} stage=arm tries=2 last=CancelledError "
        "outcome=gave_up"
    ]


# ---------------------------------------------------------------------------
# Round 2's bell: the same check, repeated before the barrier.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("lane", LANES)
@pytest.mark.parametrize("point", ["baseline", "column"])
async def test_a_bell_check_the_database_cuts_is_made_again_before_the_clock_starts(
    lane: str, point: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _ = make_engine()
    arm = await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)
    adapter = lane_adapter(lane, lakebase, aurora)
    log = cut_sources(adapter, Cut(point))
    progress = []
    open_at_the_clock: list[list[int]] = []

    async def capture(event) -> None:
        if event.phase == SafeChangePhase.CREATING and not open_at_the_clock:
            open_at_the_clock.append(still_open(log))
        progress.append(event)

    result = await engine.run(arm, capture)

    assert result.all_verified is True
    # Two connections before the bell, the cut one closed first; then the lane's own source
    # proof on the clock, which is not this check.
    assert log == [
        ("connect", 1), ("close", 1), ("connect", 2), ("close", 2), ("connect", 3), ("close", 3)
    ]
    assert open_at_the_clock == [[]]
    lines = lines_for(progress, lane)
    cut_at = lines.index((SafeChangePhase.PREFLIGHT, CUT_LINE[lane]))
    assert all(phase == SafeChangePhase.PREFLIGHT for phase, _ in lines[: cut_at + 1])
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=2 lane={lane} stage=bell tries=2 last=57P01 outcome=recovered"
    ]


@pytest.mark.parametrize("lane", LANES)
async def test_a_bell_check_cut_three_times_refuses_the_bell(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _ = make_engine()
    arm = await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)
    adapter = lane_adapter(lane, lakebase, aurora)
    log = cut_sources(adapter, Cut("baseline"), Cut("baseline"), Cut("baseline"))

    with pytest.raises(SafeChangeNotArmedError) as raised:
        await engine.run(arm)

    assert str(raised.value) == (
        "Start state changed before the bell: "
        f"{adapter.name}: terminating connection due to administrator command"
    )
    assert log == [
        ("connect", 1), ("close", 1), ("connect", 2), ("close", 2), ("connect", 3), ("close", 3)
    ]
    assert lakebase.create_calls == aurora.create_calls == 0
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=2 lane={lane} stage=bell tries=3 last=57P01 outcome=gave_up"
    ]


@pytest.mark.parametrize("lane", LANES)
async def test_a_bell_cancelled_while_its_check_is_made_again_closes_it_and_stops(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    # A towel on Round 2 cancels the run task, which is this.
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _ = make_engine()
    arm = await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)
    adapter = lane_adapter(lane, lakebase, aurora)
    held = Cut("column", error=None, hold=asyncio.Event())
    log = cut_sources(adapter, Cut("baseline"), held)

    running = asyncio.create_task(engine.run(arm))
    await asyncio.wait_for(held.reached.wait(), timeout=1)
    running.cancel()

    with pytest.raises(asyncio.CancelledError):
        await running
    assert log == [("connect", 1), ("close", 1), ("connect", 2), ("close", 2)]
    for other in (lakebase, aurora):
        assert all(connection.closed for connection in other.source_connections)
    assert lakebase.create_calls == aurora.create_calls == 0
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=2 lane={lane} stage=bell tries=2 last=CancelledError "
        "outcome=gave_up"
    ]


async def test_nothing_is_said_or_logged_when_no_check_is_cut(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _ = make_engine()
    progress = []

    async def capture(event) -> None:
        progress.append(event)

    arm = await engine.arm(CompetitorId.AURORA_SERVERLESS_V2, capture)
    result = await engine.run(arm, capture)

    assert result.all_verified is True
    assert not any("closed the connection" in event.status for event in progress)
    assert cut_warnings(caplog) == []


# ---------------------------------------------------------------------------
# Through the live connection: a cut psycopg names no SQLSTATE for is read off the connection.
# ---------------------------------------------------------------------------


class _RawCursor:
    def __init__(self, raw: _RawConnection) -> None:
        self.raw = raw
        self.row = None

    async def __aenter__(self) -> _RawCursor:
        return self

    async def __aexit__(self, *exc_info) -> None:
        return None

    async def execute(self, statement, parameters=()) -> None:
        if self.raw.cut:
            # What psycopg does when the server goes without a word: the connection reads
            # closed and broken, and the error carries no SQLSTATE.
            self.raw.closed = self.raw.broken = True
            raise psycopg.OperationalError(
                "consuming input failed: server closed the connection unexpectedly"
            )
        self.row = self.raw.answers.get(statement)

    async def fetchone(self):
        return self.row


class _RawConnection:
    def __init__(self, answers, *, cut: bool) -> None:
        self.answers = answers
        self.cut = cut
        self.closed = False
        self.broken = False
        self.close_calls = 0

    def cursor(self) -> _RawCursor:
        return _RawCursor(self)

    async def close(self) -> None:
        self.close_calls += 1
        self.closed = True


@pytest.mark.parametrize("lane", LANES)
async def test_a_live_connection_the_server_closed_without_a_word_is_made_again(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _ = make_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    answers = {
        engine.contract.baseline_sql: ("ringside@example.com", 4299, "ready"),
        engine.contract.column_sql: None,
    }
    raws = [_RawConnection(answers, cut=True), _RawConnection(answers, cut=False)]
    made: list[_RawConnection] = []

    async def connect_source(_plan):
        made.append(raws[len(made)])
        return PsycopgSafeChangeConnection(made[-1])

    adapter.connect_source = connect_source

    await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)

    assert made == raws
    assert [raw.close_calls for raw in raws] == [1, 1]
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=2 lane={lane} stage=arm tries=2 last=OperationalError "
        "outcome=recovered"
    ]
