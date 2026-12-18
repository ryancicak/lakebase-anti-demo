"""Round 3's source checks, made again on a new connection when the database cuts one.

The failure these close is Round 3's: on 2026-12-05 the AWS release bar's arm reached Aurora 4 s
into its automatic pause, and Aurora cut the arm's connection with 57P01 as the pause completed
("Could not arm recovery: Aurora Serverless v2: terminating connection due to administrator
command"). The shared reading of a cut, and Round 2's checks, are in
`test_safe_change_source_cut.py`.
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter

import psycopg
import pytest

from server.models import CompetitorId
from server.recovery import (
    RecoveryNotArmedError,
    RecoveryPhase,
    RecoveryStopControl,
    RecoveryStoppedResult,
)
from server.safe_change import LANE_READY_PREFIX
from server.safe_change_live import DataPlaneConnectionRefusedError
from tests.test_recovery import FakeRecoveryConnection, build_engine
from tests.test_safe_change_source_cut import CUT_LINE, LANES, Cut, cut_warnings, meet


@pytest.fixture(autouse=True)
def instant_aging(monkeypatch: pytest.MonkeyPatch) -> None:
    """The arm ages its row on the provider clock, reading it every 0.1 s. The fake clock moves a
    second a read, so those reads need no real pause between them."""

    real_sleep = asyncio.sleep

    async def sleep(delay, result=None):
        return await real_sleep(0 if delay == 0.1 else delay, result)

    monkeypatch.setattr(asyncio, "sleep", sleep)


class CutRecoveryConnection(FakeRecoveryConnection):
    """`FakeRecoveryConnection` from `test_recovery`, which its database can cut at one point.

    It applies its INSERT only at COMMIT, as Postgres does, so a cut before the COMMIT lands
    leaves no row, and a cut after it leaves the committed row.
    """

    def __init__(self, adapter, cut: Cut | None) -> None:
        super().__init__(adapter)
        self.cut = cut
        self.broken = False
        self.seen: Counter[str] = Counter()
        self.staged: tuple[object, ...] | None = None

    async def fetch_one(self, statement, parameters=()):
        if "WITH boundary_clock" in statement:
            point = "delete"
        elif "clock_timestamp" in statement:
            point = "clock"
        else:
            point = "select"
        await meet(self, point)
        return await super().fetch_one(statement, parameters)

    async def execute(self, statement, parameters=()) -> None:
        if "INSERT INTO public.orders" in statement:
            await meet(self, "insert")
            self.staged = tuple(parameters[1:])
            return
        await super().execute(statement, parameters)

    async def commit(self) -> None:
        landed = self.cut is not None and self.cut.landed
        if not landed:
            await meet(self, "commit")
        if self.staged is not None:
            self.adapter.source_row = self.adapter.historical_row = self.staged
            self.adapter.timeline.append((self.adapter.provider.value, "insert_committed"))
            self.staged = None
        if landed:
            await meet(self, "commit")
        await super().commit()


def cut_recovery_sources(adapter, *plan: Cut | BaseException | None) -> None:
    """The adapter's next source connections, in order: cut as each `Cut` says, refused at
    connect by an exception, or left alone. Any after `plan` are left alone."""

    queue = list(plan)

    async def connect_source(_plan):
        adapter.timeline.append((adapter.provider.value, "connect_source"))
        step = queue.pop(0) if queue else None
        if isinstance(step, BaseException):
            raise step
        return CutRecoveryConnection(adapter, step)

    adapter.connect_source = connect_source


def lane_adapter(lane: str, lakebase, aurora):
    return lakebase if lane == "lakebase" else aurora


def connects(timeline, provider: str) -> list[int]:
    return [index for index, entry in enumerate(timeline) if entry == (provider, "connect_source")]


def closes(timeline, provider: str) -> list[str]:
    return [
        event.removeprefix("close:")
        for name, event in timeline
        if name == provider and event.startswith("close:")
    ]


def lines_for(progress, lane: str) -> list[tuple[RecoveryPhase, str]]:
    return [(event.phase, event.status) for event in progress if event.lane_id == lane]


# ---------------------------------------------------------------------------
# Round 3's arm: commit and age the exact incident row.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("lane", LANES)
@pytest.mark.parametrize(
    "cut",
    [
        pytest.param({"point": "select"}, id="first-select"),
        pytest.param({"point": "insert"}, id="insert"),
        pytest.param({"point": "commit"}, id="commit-cut-before-it-lands"),
        pytest.param({"point": "commit", "landed": True}, id="commit-cut-after-it-lands"),
        pytest.param({"point": "clock"}, id="first-clock-read"),
        pytest.param({"point": "clock", "nth": 2}, id="aging-loop"),
        pytest.param({"point": "select", "nth": 2}, id="final-select"),
    ],
)
async def test_an_arm_the_database_cuts_anywhere_is_made_again_on_a_new_connection(
    lane: str, cut: dict, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _, timeline = build_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    provider = adapter.provider.value
    cut_recovery_sources(adapter, Cut(**cut))
    progress = []

    async def capture(event) -> None:
        progress.append(event)

    arm = await engine.arm(CompetitorId.AURORA_SERVERLESS_V2, capture)

    # The exact row, committed once whichever side of its COMMIT the cut fell, and aged.
    assert adapter.source_row == engine.contract.row
    assert timeline.count((provider, "insert_committed")) == 1
    assert arm.lanes[lane].evidence["incident_inserted"] is True
    assert arm.lanes[lane].evidence["exact_incident_committed"] is True
    # The cut connection is closed before the next is made; none is left open.
    assert [connection.label for connection in adapter.connections] == ["source-1", "source-2"]
    assert timeline.index((provider, "close:source-1")) < connects(timeline, provider)[1]
    assert closes(timeline, provider) == ["source-1", "source-2"]
    lines = lines_for(progress, lane)
    assert lines.count((RecoveryPhase.PREPARING_INCIDENT, CUT_LINE[lane])) == 1
    assert lines[-1][1].startswith(LANE_READY_PREFIX)
    other = "competitor" if lane == "lakebase" else "lakebase"
    assert not any("closed the connection" in status for _, status in lines_for(progress, other))
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=3 lane={lane} stage=arm tries=2 last=57P01 outcome=recovered"
    ]


@pytest.mark.parametrize("lane", LANES)
async def test_an_arm_cut_three_times_fails_as_it_did_with_the_last_cut(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _, timeline = build_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    provider = adapter.provider.value
    cut_recovery_sources(adapter, Cut("select"), Cut("commit"), Cut("clock", nth=2))
    progress = []

    async def capture(event) -> None:
        progress.append(event)

    with pytest.raises(RecoveryNotArmedError) as raised:
        await engine.arm(CompetitorId.AURORA_SERVERLESS_V2, capture)

    # The incident's own words, now after the third try.
    assert str(raised.value) == (
        f"Could not arm recovery: {adapter.name}: terminating connection due to administrator "
        "command"
    )
    assert closes(timeline, provider) == ["source-1", "source-2", "source-3"]
    assert len(connects(timeline, provider)) == 3
    assert lines_for(progress, lane).count(
        (RecoveryPhase.PREPARING_INCIDENT, CUT_LINE[lane])
    ) == 2
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=3 lane={lane} stage=arm tries=3 last=57P01 outcome=gave_up"
    ]


@pytest.mark.parametrize("lane", LANES)
@pytest.mark.parametrize(
    ("cut", "last"),
    [
        pytest.param(
            {"point": "insert", "error": lambda: psycopg.errors.ConnectionFailure("lost")},
            "08006",
            id="class-08",
        ),
        pytest.param(
            {
                "point": "clock",
                "nth": 2,
                "error": lambda: psycopg.OperationalError(
                    "consuming input failed: server closed the connection unexpectedly"
                ),
                "gone": True,
            },
            "OperationalError",
            id="no-sqlstate-on-a-closed-connection",
        ),
        pytest.param(
            {
                "point": "select",
                "error": lambda: psycopg.InterfaceError("the connection is lost"),
                "gone": True,
            },
            "InterfaceError",
            id="interface-error-on-a-closed-connection",
        ),
    ],
)
async def test_an_arm_reads_a_cut_as_round_2_does(
    lane: str, cut: dict, last: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _, timeline = build_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    cut_recovery_sources(adapter, Cut(**cut))

    await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)

    assert closes(timeline, adapter.provider.value) == ["source-1", "source-2"]
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=3 lane={lane} stage=arm tries=2 last={last} "
        "outcome=recovered"
    ]


@pytest.mark.parametrize("lane", LANES)
@pytest.mark.parametrize(
    ("cut", "message"),
    [
        pytest.param(
            {
                "point": "insert",
                "error": lambda: psycopg.errors.UniqueViolation(
                    'duplicate key value violates unique constraint "orders_pkey"'
                ),
            },
            'duplicate key value violates unique constraint "orders_pkey"',
            id="a-unique-violation",
        ),
        pytest.param(
            {
                "point": "clock",
                "error": lambda: psycopg.errors.QueryCanceled("statement timeout"),
                "gone": True,
            },
            "statement timeout",
            id="another-sqlstate",
        ),
        pytest.param(
            {"point": "select", "error": lambda: psycopg.OperationalError("client side")},
            "client side",
            id="no-sqlstate-on-an-open-connection",
        ),
    ],
)
async def test_an_arm_that_fails_any_other_way_fails_at_once(
    lane: str, cut: dict, message: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _, timeline = build_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    cut_recovery_sources(adapter, Cut(**cut))
    progress = []

    async def capture(event) -> None:
        progress.append(event)

    with pytest.raises(RecoveryNotArmedError) as raised:
        await engine.arm(CompetitorId.AURORA_SERVERLESS_V2, capture)

    assert str(raised.value) == f"Could not arm recovery: {adapter.name}: {message}"
    assert len(connects(timeline, adapter.provider.value)) == 1
    assert closes(timeline, adapter.provider.value) == ["source-1"]
    assert not any("closed the connection" in event.status for event in progress)
    assert cut_warnings(caplog) == []


@pytest.mark.parametrize("lane", LANES)
async def test_an_arm_refused_at_connect_or_on_wrong_data_fails_at_once(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _, timeline = build_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    cut_recovery_sources(adapter, DataPlaneConnectionRefusedError(adapter.name, "28P01"))

    with pytest.raises(RecoveryNotArmedError) as refused:
        await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)

    assert str(refused.value) == (
        f"Could not arm recovery: {adapter.name}: {adapter.name} data-plane connection was refused"
    )
    assert len(connects(timeline, adapter.provider.value)) == 1

    engine, lakebase, aurora, _, timeline = build_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    adapter.source_row = ("someone-else@example.com", 1, "foreign", engine.contract.created_at)
    cut_recovery_sources(adapter)

    with pytest.raises(RecoveryNotArmedError) as wrong:
        await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)

    assert str(wrong.value) == (
        f"Could not arm recovery: {adapter.name}: "
        "The deterministic recovery order exists with different data"
    )
    assert closes(timeline, adapter.provider.value) == ["source-1"]
    assert cut_warnings(caplog) == []


@pytest.mark.parametrize("lane", LANES)
async def test_an_arm_refused_at_its_new_connect_fails_with_that_refusal(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _, timeline = build_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    cut_recovery_sources(
        adapter, Cut("select"), DataPlaneConnectionRefusedError(adapter.name, "28P01")
    )

    with pytest.raises(RecoveryNotArmedError) as raised:
        await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)

    assert str(raised.value) == (
        f"Could not arm recovery: {adapter.name}: {adapter.name} data-plane connection was refused"
    )
    assert len(connects(timeline, adapter.provider.value)) == 2
    assert closes(timeline, adapter.provider.value) == ["source-1"]
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=3 lane={lane} stage=arm tries=2 last=28P01 outcome=gave_up"
    ]


@pytest.mark.parametrize("lane", LANES)
async def test_an_arm_cancelled_while_it_is_made_again_closes_its_connection_and_stops(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _, timeline = build_engine()
    adapter = lane_adapter(lane, lakebase, aurora)
    held = Cut("clock", nth=2, error=None, hold=asyncio.Event())
    cut_recovery_sources(adapter, Cut("insert"), held)

    arming = asyncio.create_task(engine.arm(CompetitorId.AURORA_SERVERLESS_V2))
    await asyncio.wait_for(held.reached.wait(), timeout=1)
    arming.cancel()

    with pytest.raises(asyncio.CancelledError):
        await arming
    assert closes(timeline, adapter.provider.value) == ["source-1", "source-2"]
    assert all(connection.closed for connection in (*lakebase.connections, *aurora.connections))
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=3 lane={lane} stage=arm tries=2 last=CancelledError "
        "outcome=gave_up"
    ]


# ---------------------------------------------------------------------------
# Round 3's bell: the recheck whose connection makes the timed DELETE.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("lane", LANES)
async def test_a_bell_recheck_the_database_cuts_hands_one_new_connection_to_the_delete(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _, timeline = build_engine()
    arm = await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)
    adapter = lane_adapter(lane, lakebase, aurora)
    provider = adapter.provider.value
    cut_recovery_sources(adapter, Cut("select"))
    progress = []
    open_at_the_bell: dict[str, list[str]] = {}

    async def on_progress(event) -> None:
        progress.append(event)

    async def on_started() -> None:
        timeline.append(("shared", "run_started"))
        for name, candidate in (("lakebase", lakebase), ("competitor", aurora)):
            open_at_the_bell[name] = [c.label for c in candidate.connections if not c.closed]

    result = await engine.run(arm, on_progress=on_progress, on_started=on_started)

    assert result.all_verified is True
    # The arm's connection was source-1; the recheck's cut one is source-2, and its new one,
    # source-3, is the only one open at the bell, and the one the timed DELETE commits on.
    other = "competitor" if lane == "lakebase" else "lakebase"
    assert open_at_the_bell == {lane: ["source-3"], other: ["source-2"]}
    assert timeline.index((provider, "close:source-2")) < connects(timeline, provider)[2]
    bell = timeline.index(("shared", "run_started"))
    assert timeline.index((provider, "commit:source-3"), bell) > bell
    assert all(connection.closed for connection in (*lakebase.connections, *aurora.connections))
    lines = lines_for(progress, lane)
    said = lines.index((RecoveryPhase.PREPARING_INCIDENT, CUT_LINE[lane]))
    deleting = lines.index(
        (RecoveryPhase.DELETING_INCIDENT, "Deleting the exact incident at the timed boundary")
    )
    assert said < deleting
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=3 lane={lane} stage=bell tries=2 last=57P01 outcome=recovered"
    ]


@pytest.mark.parametrize("lane", LANES)
async def test_a_bell_recheck_cut_three_times_refuses_the_bell_and_leaves_nothing_open(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _, timeline = build_engine()
    arm = await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)
    adapter = lane_adapter(lane, lakebase, aurora)
    cut_recovery_sources(adapter, Cut("select"), Cut("select"), Cut("select"))

    with pytest.raises(RecoveryNotArmedError) as raised:
        await engine.run(arm)

    assert str(raised.value) == (
        "Start state changed before the bell: terminating connection due to administrator command"
    )
    assert closes(timeline, adapter.provider.value)[-3:] == ["source-2", "source-3", "source-4"]
    # The other lane's rechecked connection is closed by the refusal, and nothing was deleted.
    assert all(connection.closed for connection in (*lakebase.connections, *aurora.connections))
    assert lakebase.source_row == aurora.source_row == engine.contract.row
    assert not any(event == "delete_cte" for _, event in timeline)
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=3 lane={lane} stage=bell tries=3 last=57P01 outcome=gave_up"
    ]


def _refused_at_connect(adapter, engine) -> None:
    cut_recovery_sources(adapter, DataPlaneConnectionRefusedError(adapter.name, "28P01"))


def _row_changed(adapter, engine) -> None:
    adapter.source_row = ("someone-else@example.com", 1, "foreign", engine.contract.created_at)
    cut_recovery_sources(adapter)


def _another_sqlstate(adapter, engine) -> None:
    cut_recovery_sources(
        adapter, Cut("select", error=lambda: psycopg.errors.QueryCanceled("statement timeout"))
    )


@pytest.mark.parametrize("lane", LANES)
@pytest.mark.parametrize(
    ("setup", "message"),
    [
        pytest.param(
            _refused_at_connect, "{name} data-plane connection was refused", id="28P01-at-connect"
        ),
        pytest.param(_row_changed, "Exact incident row changed before the bell", id="wrong-row"),
        pytest.param(_another_sqlstate, "statement timeout", id="another-sqlstate"),
    ],
)
async def test_a_bell_recheck_that_fails_any_other_way_fails_at_once(
    lane: str, setup, message: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _, timeline = build_engine()
    arm = await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)
    adapter = lane_adapter(lane, lakebase, aurora)
    before = len(connects(timeline, adapter.provider.value))
    setup(adapter, engine)

    with pytest.raises(RecoveryNotArmedError) as raised:
        await engine.run(arm)

    assert str(raised.value) == (
        "Start state changed before the bell: " + message.format(name=adapter.name)
    )
    assert len(connects(timeline, adapter.provider.value)) == before + 1
    assert all(c.closed for c in (*lakebase.connections, *aurora.connections))
    assert cut_warnings(caplog) == []


@pytest.mark.parametrize("sibling_already_connected", [False, True])
@pytest.mark.parametrize("lane", LANES)
async def test_a_bell_cancelled_while_its_recheck_is_made_again_closes_it_and_stops(
    lane: str, caplog: pytest.LogCaptureFixture, sibling_already_connected: bool,
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _, timeline = build_engine()
    arm = await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)
    adapter = lane_adapter(lane, lakebase, aurora)
    other = aurora if adapter is lakebase else lakebase
    held = Cut("select", error=None, hold=asyncio.Event())
    sibling = Cut("select", error=None, hold=asyncio.Event())
    cut_recovery_sources(adapter, Cut("select"), held)
    # A sibling that already returned its connection cannot close it on
    # cancellation: that is the coordinator's responsibility.
    if sibling_already_connected:
        sibling.hold.set()
    cut_recovery_sources(other, sibling)

    running = asyncio.create_task(engine.run(arm, stop_control=RecoveryStopControl()))
    await asyncio.wait_for(asyncio.gather(held.reached.wait(), sibling.reached.wait()), timeout=1)
    running.cancel()

    with pytest.raises(asyncio.CancelledError):
        await running
    assert closes(timeline, adapter.provider.value)[-2:] == ["source-2", "source-3"]
    assert all(connection.closed for connection in (*lakebase.connections, *aurora.connections))
    assert lakebase.source_row == aurora.source_row == engine.contract.row
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=3 lane={lane} stage=bell tries=2 last=CancelledError "
        "outcome=gave_up"
    ]


@pytest.mark.parametrize("lane", LANES)
async def test_a_towel_thrown_while_a_recheck_is_made_again_stops_the_bout_at_the_bell(
    lane: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, lakebase, aurora, _, timeline = build_engine()
    arm = await engine.arm(CompetitorId.AURORA_SERVERLESS_V2)
    adapter = lane_adapter(lane, lakebase, aurora)
    held = Cut("select", error=None, hold=asyncio.Event())
    cut_recovery_sources(adapter, Cut("select"), held)
    stop = RecoveryStopControl()

    running = asyncio.create_task(engine.run(arm, stop_control=stop))
    await asyncio.wait_for(held.reached.wait(), timeout=1)
    stop.request(cutoff_ns=1)
    assert held.hold is not None
    held.hold.set()
    result = await asyncio.wait_for(running, timeout=1)

    # Round 3's towel stops unfinished recovery work; the recheck is before any of it, so it
    # ends and the bout stops at the barrier, with nothing deleted and nothing restored.
    assert isinstance(result, RecoveryStoppedResult)
    assert result.lanes == {}
    assert result.launch_skew_ms is None  # no two first actions were observed
    assert result.restore_started is False
    assert lakebase.source_row == aurora.source_row == engine.contract.row
    assert not any(event == "delete_cte" for _, event in timeline)
    assert lakebase.create_calls == aurora.create_calls == 0
    assert "source-2" in closes(timeline, adapter.provider.value)
    assert all(connection.closed for connection in (*lakebase.connections, *aurora.connections))
    assert cut_warnings(caplog) == [
        f"source_connection_cut round=3 lane={lane} stage=bell tries=2 last=57P01 outcome=recovered"
    ]


async def test_nothing_is_said_or_logged_when_no_recheck_is_cut(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="server.safe_change")
    engine, _, _, _, _ = build_engine()
    arming = []
    running = []

    async def capture_arm(event) -> None:
        arming.append(event)

    async def capture_run(event) -> None:
        running.append(event)

    arm = await engine.arm(CompetitorId.AURORA_SERVERLESS_V2, capture_arm)
    result = await engine.run(arm, on_progress=capture_run)

    assert result.all_verified is True
    assert not any("closed the connection" in event.status for event in (*arming, *running))
    # The bell's recheck says something only when it is cut.
    assert not any(event.phase == RecoveryPhase.PREPARING_INCIDENT for event in running)
    assert cut_warnings(caplog) == []
