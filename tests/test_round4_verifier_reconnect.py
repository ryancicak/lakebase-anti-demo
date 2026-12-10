"""Round 4's verifier reads through a lost connection on a new one.

2026-10-02, rc9's release bar: a Round 4 Prepare against RDS failed with AdminShutdown
("terminating connection due to administrator command") six seconds after its head-start
connection to Lakebase opened. Round 4's Lakebase compute suspends after a minute with no
query, an open but idle connection doesn't keep it awake, and Prepare checks the Delta source
and the parked lanes before it reads.
"""

from __future__ import annotations

import inspect
import logging
from types import SimpleNamespace

import psycopg
import pytest
from psycopg import sql

from server.model_score import ModelScoreRow
from server.round4_race import Round4RaceError
from server.round4_race_live import GlueWriterLane, LakebaseSyncLane, PostgresReader

ROW = ("entity-1", 0.75, "model-v1", "nonce-1")
BASELINE = ModelScoreRow(
    entity_id="entity-1", score=0.75, model_version="model-v1", proof_nonce="nonce-1"
)
SHUT_DOWN = psycopg.errors.AdminShutdown("terminating connection due to administrator command")


class _Cursor:
    def __init__(self, connection: _Connection) -> None:
        self._connection = connection

    async def __aenter__(self) -> _Cursor:
        return self

    async def __aexit__(self, *exc) -> bool:
        return False

    async def execute(self, query, params) -> None:
        self._connection.executed.append(params)
        if self._connection.fail is not None:
            raise self._connection.fail

    async def fetchall(self) -> list[tuple]:
        return list(self._connection.rows)


class _Connection:
    def __init__(self, *, rows=(ROW,), fail: Exception | None = None) -> None:
        self.rows = rows
        self.fail = fail
        self.executed: list[tuple] = []
        self.closed = False

    def cursor(self) -> _Cursor:
        return _Cursor(self)

    async def close(self) -> None:
        self.closed = True


class _Reconnect:
    def __init__(self, *results) -> None:
        self.results = list(results)
        self.calls = 0

    async def __call__(self) -> _Connection:
        self.calls += 1
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result


def _reader(connection: _Connection, reconnect=None) -> PostgresReader:
    return PostgresReader(connection, sql.Identifier("scores", "model_scores"), reconnect=reconnect)


@pytest.mark.parametrize(
    "lost",
    [
        SHUT_DOWN,
        psycopg.OperationalError("the connection is closed"),
        psycopg.InterfaceError("the connection is lost"),
    ],
    ids=["admin-shutdown", "closed", "interface"],
)
async def test_a_read_whose_connection_was_lost_reads_again_on_a_new_one(lost) -> None:
    first = _Connection(fail=lost)
    second = _Connection()
    reconnect = _Reconnect(second)

    row = await _reader(first, reconnect).read("entity-1")

    assert row == BASELINE
    assert first.closed
    assert reconnect.calls == 1
    assert second.executed == [("entity-1",)]


async def test_without_a_way_to_reconnect_the_lost_connection_is_raised() -> None:
    with pytest.raises(psycopg.errors.AdminShutdown):
        await _reader(_Connection(fail=SHUT_DOWN)).read("entity-1")


async def test_a_query_error_is_not_a_lost_connection() -> None:
    reconnect = _Reconnect(_Connection())

    with pytest.raises(psycopg.errors.UndefinedTable):
        await _reader(
            _Connection(fail=psycopg.errors.UndefinedTable("relation does not exist")), reconnect
        ).read("entity-1")

    assert reconnect.calls == 0


async def test_one_new_connection_per_read_and_a_second_loss_is_raised() -> None:
    reconnect = _Reconnect(_Connection(fail=SHUT_DOWN))

    with pytest.raises(psycopg.errors.AdminShutdown):
        await _reader(_Connection(fail=SHUT_DOWN), reconnect).read("entity-1")

    assert reconnect.calls == 1


async def test_a_reconnect_that_fails_is_raised_and_the_next_read_tries_again() -> None:
    """The race polls on: one read's failed reconnect leaves the next read to reconnect."""

    reconnect = _Reconnect(psycopg.OperationalError("connection refused"), _Connection())
    reader = _reader(_Connection(fail=SHUT_DOWN), reconnect)

    with pytest.raises(psycopg.OperationalError):
        await reader.read("entity-1")
    assert await reader.read("entity-1") == BASELINE
    assert reconnect.calls == 2


async def test_two_rows_for_one_key_is_still_refused_after_a_reconnect() -> None:
    reconnect = _Reconnect(_Connection(rows=(ROW, ROW)))

    with pytest.raises(Round4RaceError):
        await _reader(_Connection(fail=SHUT_DOWN), reconnect).read("entity-1")


@pytest.mark.parametrize("lane", [LakebaseSyncLane, GlueWriterLane])
def test_both_lanes_give_their_verifier_a_way_to_reconnect(lane) -> None:
    source = inspect.getsource(lane.open_reader)
    assert "reconnect=self._connect_verifier" in source
    assert "await self._connect_verifier()" in source


# ---------------------------------------------------------------------------
# Lakebase's verifier connect, made again while the compute is still starting.
#
# 2026-12-09: a Round 3 arm's one Lakebase connect gave up while the compute was still
# starting, and Round 4's verifier opened its connection the same way, before the bell. It is
# now made again (`server/lakebase_connect.py`). The reader's reconnect, which the race makes at
# its next 250 ms read while the lane's clock runs, stays one attempt.
# ---------------------------------------------------------------------------


class _WakeClock:
    """The lane's clock and sleep: time moves only when a pause or an attempt moves it."""

    def __init__(self) -> None:
        self.now = 0.0
        self.pauses: list[float] = []

    def __call__(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.pauses.append(seconds)
        self.now += seconds


class _Workspace:
    """The SDK lookups a verifier connection makes, counted."""

    def __init__(self) -> None:
        self.lookups: list[str] = []
        self.postgres = SimpleNamespace(
            get_endpoint=self._endpoint, generate_database_credential=self._credential
        )
        self.current_user = SimpleNamespace(me=self._me)

    def _endpoint(self, name: str) -> dict:
        self.lookups.append("endpoint")
        return {"status": {"hosts": {"host": "verifier.database.us-west-2.cloud.databricks.com"}}}

    def _credential(self, name: str) -> SimpleNamespace:
        self.lookups.append("credential")
        return SimpleNamespace(token="oauth-token")

    def _me(self) -> SimpleNamespace:
        self.lookups.append("user")
        return SimpleNamespace(user_name="app-principal")


class _Logins:
    """psycopg's connect: each attempt, in order, raises what a step builds or returns the
    step, taking `attempt_seconds` on the clock as an attempt that runs out its timeout does."""

    def __init__(self, clock: _WakeClock, *steps, attempt_seconds: float = 0.0) -> None:
        self.clock = clock
        self.steps = list(steps)
        self.attempt_seconds = attempt_seconds
        self.calls: list[dict] = []

    async def __call__(self, **arguments) -> _Connection:
        self.calls.append(arguments)
        self.clock.now += self.attempt_seconds
        step = self.steps.pop(0)
        if isinstance(step, _Connection):
            return step
        raise step()


def _lakebase_lane(workspace: _Workspace, clock: _WakeClock) -> LakebaseSyncLane:
    config = SimpleNamespace(
        pipeline_id="pipeline-1",
        endpoint_name="projects/round4/branches/production/endpoints/primary",
        database_user="",
        port=5432,
        physical_database="databricks_postgres",
        connect_timeout_seconds=30.0,
        physical_schema="scores",
        physical_table="model_scores",
    )
    return LakebaseSyncLane(
        SimpleNamespace(),  # type: ignore[arg-type]
        SimpleNamespace(workspace=workspace, config=config),  # type: ignore[arg-type]
        SimpleNamespace(),  # type: ignore[arg-type]
        sleep=clock.sleep,
        clock=clock,
    )


def _logins(monkeypatch: pytest.MonkeyPatch, logins: _Logins) -> _Logins:
    monkeypatch.setattr(psycopg.AsyncConnection, "connect", staticmethod(logins))
    return logins


def _waited(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == "server.lakebase_connect" and record.levelno == logging.WARNING
    ]


def _starting() -> psycopg.OperationalError:
    return psycopg.errors.CannotConnectNow("the database system is starting up")


@pytest.mark.parametrize(
    ("failure", "last"),
    [
        (lambda: psycopg.OperationalError("connection is bad"), "OperationalError"),
        (lambda: psycopg.errors.ConnectionTimeout("timeout expired"), "ConnectionTimeout"),
        (_starting, "57P03"),
    ],
    ids=["no-sqlstate", "timeout", "57P03"],
)
async def test_the_lakebase_verifier_opens_through_a_compute_still_starting(
    monkeypatch, caplog, failure, last
) -> None:
    caplog.set_level(logging.WARNING, logger="server.lakebase_connect")
    clock = _WakeClock()
    workspace = _Workspace()
    logins = _logins(monkeypatch, _Logins(clock, failure, _Connection()))

    reader = await _lakebase_lane(workspace, clock).open_reader()

    assert await reader.read("entity-1") == BASELINE
    assert len(logins.calls) == 2 and logins.calls[0] == logins.calls[1]
    assert logins.calls[0]["connect_timeout"] == 30
    # The endpoint, the credential and the user are looked up once for both attempts.
    assert sorted(workspace.lookups) == ["credential", "endpoint", "user"]
    assert clock.pauses == [0.5]
    assert _waited(caplog) == [
        f"lakebase_connect_waited round=4 attempts=2 seconds=0.5 last={last} outcome=connected"
    ]


async def test_a_refused_verifier_login_is_not_made_again(monkeypatch, caplog) -> None:
    caplog.set_level(logging.WARNING, logger="server.lakebase_connect")

    def refused() -> psycopg.OperationalError:
        return psycopg.errors.InvalidPassword("password authentication failed")

    clock = _WakeClock()
    logins = _logins(monkeypatch, _Logins(clock, refused))

    with pytest.raises(psycopg.errors.InvalidPassword):
        await _lakebase_lane(_Workspace(), clock).open_reader()

    assert (len(logins.calls), clock.pauses, _waited(caplog)) == (1, [], [])

    # Refused once the compute has started, the connect ends there too, and says so.
    logins = _logins(monkeypatch, _Logins(clock, _starting, refused))

    with pytest.raises(psycopg.errors.InvalidPassword):
        await _lakebase_lane(_Workspace(), clock).open_reader()

    assert (len(logins.calls), clock.pauses) == (2, [0.5])
    assert _waited(caplog) == [
        "lakebase_connect_waited round=4 attempts=2 seconds=0.5 last=28P01 outcome=gave_up"
    ]


async def test_the_readers_reconnect_makes_one_attempt_while_the_lanes_clock_runs(
    monkeypatch, caplog
) -> None:
    """The race reconnects at its next read while the lane's clock runs, and checks its bound
    after each read, so a reconnect that waited for the compute could hold a read past the bound.
    It makes one attempt, as it always has: one connect timeout, no pause, no wait."""

    caplog.set_level(logging.WARNING, logger="server.lakebase_connect")
    clock = _WakeClock()
    workspace = _Workspace()
    lost = _Connection(fail=SHUT_DOWN)
    logins = _logins(monkeypatch, _Logins(clock, _starting, lost, _starting, attempt_seconds=30.0))
    reader = await _lakebase_lane(workspace, clock).open_reader()
    assert (len(logins.calls), clock.pauses) == (2, [0.5])
    before = clock.now

    with pytest.raises(psycopg.errors.CannotConnectNow):
        await reader.read("entity-1")

    assert len(logins.calls) == 3
    assert clock.pauses == [0.5]
    assert clock.now - before == 30.0
    assert lost.closed
    # The reconnect mints its own credential, once, as it always has.
    assert workspace.lookups.count("credential") == 2
    # The one line is the open's, before the bell: the reconnect did not wait.
    assert _waited(caplog) == [
        "lakebase_connect_waited round=4 attempts=2 seconds=60.5 last=57P03 outcome=connected"
    ]
