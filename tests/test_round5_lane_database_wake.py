"""A Lakebase lane released long after its arm makes sure Lakebase answers before its clients go.

On 2026-12-04 a Round 5 bout rung 150 s after its arm lost its Lakebase lane about 26 s after the
bell, with no client logged in. The installer suspends a Lakebase compute 60 s after its last
query, the lane's observers had queried it last at the arm, and the bell released the lane's
clients onto a compute that took longer than the harness's 20-second login limit to start: every
login of the first wave timed out together (`connect_timeout`, terminal on the first failure on
AWS and Azure).

So a Lakebase lane released 30 s or more after its workers reported ready first opens one observer
connection and runs one query, patiently, after T0 and before the barrier releases its four workers
(`connection_spike_runner._wake_lane_database`). These tests drive the real
`_execute_sharded_fanin`, and the observer's own login and query (`round5_fanin.DirectObserver`),
against a fake resident pool, fake workers and a fake database on a model clock, so nothing waits
out 31 or 120 seconds for real. Two tests at the end use a real socket.
"""

from __future__ import annotations

import ast
import asyncio
import gc
import json
import math
import queue
import socket
import threading
import time
from pathlib import Path
from typing import Any

import psycopg
import pytest

from runner import connection_spike_runner as runner
from server import round5_control
from server.lifecycle import LAKEBASE_SUSPEND_SECONDS
from tests.test_connection_fanin import worker_result as exact_worker_result
from tests.test_gcp_runner import SEALED_HARNESS_SHA256, SEALED_RETRYABLE_CODES

fanin = runner.fanin
WORKERS = range(fanin.WORKER_COUNT)
RUN_ID = "job-lane-database-wake"
DIGEST = "prepared-digest-lane-database-wake"
#: The lane's observer descriptor as `_execute_fanin_request` expands it: the direct host and the
#: observer role. Documentation names and fixture values only.
OBSERVER_DATABASE = {
    "host": "lakebase-direct.example.test",
    "port": 5432,
    "dbname": "databricks_postgres",
    "user": fanin.OBSERVER_ROLE,
    "password": "fixture-only",
    "credential_sha256": "b" * 64,
}
CLIENT_DATABASE = {
    **OBSERVER_DATABASE,
    "host": "lakebase-pooler.example.test",
    "user": fanin.CLIENT_ROLE,
    "credential_sha256": "a" * 64,
}
#: When the bell comes after the arm in the 2026-12-04 bout.
TALKED_FOR_SECONDS = 150.0
#: How long after the bell the suspended compute first answers, in these tests.
STARTS_AFTER_SECONDS = 31.0


# --------------------------------------------------------------------------- #
# The model clock: the parent's loop time and the observer's own, moved only by the test and
# by the observer's pauses between logins.
# --------------------------------------------------------------------------- #
class _Clock:
    def __init__(self) -> None:
        self.now = 1_000.0


def _use_model_clock(monkeypatch: pytest.MonkeyPatch, clock: _Clock) -> None:
    """Give the runner's and the fan-in's loop time the test's clock, and make the fan-in's
    pauses move it. Only the two modules' own `asyncio` names are replaced: the loop running the
    test, and every timer on it, keeps real time."""

    real = asyncio

    class Loop:
        def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
            self._loop = loop

        def __getattr__(self, name: str) -> object:
            return getattr(self._loop, name)

        def time(self) -> float:
            return clock.now

    class AsyncioOnTheModelClock:
        def __getattr__(self, name: str) -> object:
            return getattr(real, name)

        def get_running_loop(self) -> Loop:
            return Loop(real.get_running_loop())

    class FaninAsyncio(AsyncioOnTheModelClock):
        async def sleep(self, seconds: float, result: object = None) -> object:
            clock.now += seconds
            await real.sleep(0)
            return result

    monkeypatch.setattr(runner, "asyncio", AsyncioOnTheModelClock())
    monkeypatch.setattr(fanin, "asyncio", FaninAsyncio())


# --------------------------------------------------------------------------- #
# The lane's Lakebase, as the wake's logins and queries find it.
# --------------------------------------------------------------------------- #
class _Connection:
    def __init__(self, database: _Database, number: int) -> None:
        self.database = database
        self.number = number
        self.closed = False
        self.broken = False
        self.statements: list[str] = []

    def cursor(self) -> _Cursor:
        return _Cursor(self)

    async def commit(self) -> None:
        self.database.log.append(f"commit {self.number}")

    async def close(self) -> None:
        if not self.closed:
            self.database.log.append(f"close {self.number}")
        self.closed = True


class _Cursor:
    def __init__(self, connection: _Connection) -> None:
        self.connection = connection

    async def __aenter__(self) -> _Cursor:
        return self

    async def __aexit__(self, *unused: object) -> None:
        return None

    async def execute(
        self, statement: str, params: object = None, *, prepare: object = None
    ) -> None:
        del params, prepare
        connection = self.connection
        database = connection.database
        connection.statements.append(" ".join(statement.split()))
        outcome = database.queries.pop(0) if database.queries else "answer"
        if outcome == "hang":
            # Unanswered: the time the query's own bound would take passes on the model clock.
            database.clock.now += fanin.CONNECT_TIMEOUT_SECONDS
            if database.on_hang is not None:
                database.on_hang()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                state = "closed" if connection.closed else "open"
                database.log.append(f"query {connection.number} cancelled, connection {state}")
                raise
        if isinstance(outcome, BaseException):
            database.log.append(f"query {connection.number} failed")
            raise outcome
        database.log.append(f"query {connection.number} answered")

    async def fetchone(self) -> tuple[str]:
        return (fanin.OBSERVER_ROLE,)


class _Database:
    """A compute that answers from `starts_at` on the model clock (never, when None).

    Before that a login is `refused` at once, or, `silent`, runs out its own connect limit as
    libpq's does, unless the compute starts first. `queries` scripts each query in turn: "answer",
    "hang", or an exception to raise.
    """

    def __init__(
        self,
        clock: _Clock,
        *,
        starts_at: float | None = None,
        login: str = "refused",
        queries: list[object] | None = None,
    ) -> None:
        self.clock = clock
        self.starts_at = starts_at
        self.login = login
        self.queries = list(queries or [])
        self.attempts: list[dict[str, Any]] = []
        self.connections: list[_Connection] = []
        self.log: list[str] = []
        self.on_attempt: Any = None
        self.on_hang: Any = None
        self.answered_at: float | None = None

    @property
    def open_connections(self) -> list[_Connection]:
        return [connection for connection in self.connections if not connection.closed]

    def awake(self) -> bool:
        return self.starts_at is not None and self.clock.now >= self.starts_at

    async def connect(
        self,
        descriptor: dict[str, object],
        *,
        application_name: str,
        trust_bundle_path: Path | None,
        tls_mode: str,
        connect_timeout_seconds: float,
    ) -> _Connection:
        self.attempts.append(
            {
                "descriptor": dict(descriptor),
                "application_name": application_name,
                "trust_bundle_path": trust_bundle_path,
                "tls_mode": tls_mode,
                "connect_timeout_seconds": connect_timeout_seconds,
                "at": self.clock.now,
            }
        )
        if self.on_attempt is not None:
            await self.on_attempt(len(self.attempts))
        if not self.awake():
            if self.login == "refused":
                self.log.append("login refused")
                raise psycopg.OperationalError("connection refused")
            if self.starts_at is None or self.clock.now + connect_timeout_seconds < self.starts_at:
                self.clock.now += connect_timeout_seconds
                self.log.append("login timed out")
                raise psycopg.errors.ConnectionTimeout("connection timeout expired")
            self.clock.now = self.starts_at
        connection = _Connection(self, len(self.connections) + 1)
        self.connections.append(connection)
        self.log.append(f"login {connection.number}")
        return connection


def _use_database(monkeypatch: pytest.MonkeyPatch, database: _Database) -> None:
    """The observer's one connection path (`DirectObserver._connect`) reaches this database."""

    monkeypatch.setattr(fanin, "connect_runner_database", database.connect)


# --------------------------------------------------------------------------- #
# A resident pool whose four workers are threads that keep the parent's barrier protocol.
# --------------------------------------------------------------------------- #
class _Value:
    def __init__(self) -> None:
        self.value = 0
        self._lock = threading.Lock()

    def get_lock(self) -> threading.Lock:
        return self._lock


class _Process:
    """What the parent's bookkeeping sees of a worker. Its pid is 0, so host telemetry skips it."""

    def __init__(self, index: int) -> None:
        self.name = f"round5-resident-fanin-{index}"
        self.pid = 0
        self.exitcode = None
        self._alive = True

    def is_alive(self) -> bool:
        return self._alive

    def join(self, timeout: float | None = None) -> None:
        del timeout

    def terminate(self) -> None:
        self._alive = False


class _Pool:
    worker_ready_indexes = tuple(WORKERS)

    def __init__(self, clock: _Clock, database: _Database, lane_id: str) -> None:
        self.clock = clock
        self.database = database
        self.lane_id = lane_id
        self.context = None
        self.control_queue: queue.Queue = queue.Queue()
        self.result_queue: queue.Queue = queue.Queue()
        self.release_event = threading.Event()
        self.hold_prepare_event = threading.Event()
        self.hold_epoch_event = threading.Event()
        self.sample_release_event = threading.Event()
        self.teardown_event = threading.Event()
        self.cancel_event = threading.Event()
        self.release_ns = _Value()
        self.hold_ns = _Value()
        self.processes = [_Process(index) for index in WORKERS]
        #: What each worker saw when the release reached it: released or cancelled, the model
        #: time, whether the wake's query had answered, and how many wake connections were open.
        self.seen_at_release: dict[int, tuple[str, float, bool, int]] = {}
        self.errors: list[BaseException] = []
        self.threads: list[threading.Thread] = []
        self.first_attempt_release_ns: int | None = None

    def submit(self, request: dict[str, object]) -> None:
        for index in WORKERS:
            thread = threading.Thread(target=self._work, args=(dict(request), index), daemon=True)
            self.threads.append(thread)
            thread.start()

    def _work(self, request: dict[str, object], index: int) -> None:
        lane_id = self.lane_id
        try:
            self.control_queue.put(
                (
                    "ready",
                    index,
                    {
                        "run_id": RUN_ID,
                        "worker_index": index,
                        "worker_pid": 4096 + index,
                        "runner_harness_sha256": runner.LOADED_RUNNER_HARNESS_SHA256,
                        "request_sha256": DIGEST,
                    },
                )
            )
            assert self.release_event.wait(30)
            # As `_await_process_event` does: cleanup sets the cancellation before the release.
            released = not self.cancel_event.is_set()
            self.seen_at_release[index] = (
                "released" if released else "cancelled",
                self.clock.now,
                any("answered" in line for line in self.database.log),
                len(self.database.open_connections),
            )
            if not released:
                return
            release_ns = self.release_ns.value
            proof = {
                lane_id: {
                    "initiated": fanin.PARTITION_CLIENTS_PER_LANE,
                    "authenticated": fanin.PARTITION_CLIENTS_PER_LANE,
                    "held": fanin.PARTITION_CLIENTS_PER_LANE,
                    "terminal_failures": 0,
                    "cancelled": 0,
                    "target_elapsed_ns": 1,
                    "run_id": RUN_ID,
                    "lane_id": lane_id,
                    "worker_index": index,
                    "release_ns": release_ns,
                }
            }
            for milestone, offset in (
                ("first_socket_initiated", 10 + index),
                ("first_client_authenticated", 20 + index),
            ):
                self.control_queue.put(
                    (
                        "milestone",
                        index,
                        {
                            "protocol": fanin.PROTOCOL,
                            "schema_version": fanin.SCHEMA_VERSION,
                            "lane_id": lane_id,
                            "milestone": milestone,
                            "milestone_monotonic_ns": release_ns + offset,
                        },
                    )
                )
            self.control_queue.put(("ramp_ready", index, proof))
            assert self.hold_prepare_event.wait(30)
            self.control_queue.put(("hold_prepared", index, proof))
            assert self.hold_epoch_event.wait(30)
            self.control_queue.put(("hold_committed", index, proof, self.hold_ns.value))
            assert self.sample_release_event.wait(30)
            self.control_queue.put(("teardown_ready", index))
            assert self.teardown_event.wait(30)
            result = exact_worker_result(index, release_ns=release_ns)
            result["lanes"] = [lane for lane in result["lanes"] if lane["lane_id"] == lane_id]
            result["hold_ns"] = self.hold_ns.value
            result["run_id"] = RUN_ID
            result["lanes"][0]["time_to_target_ns"] = 1
            result["lanes"][0]["time_to_target_ms"] = 0.000001
            result["lanes"][0]["achieved_elapsed_ms"] = (
                (self.hold_ns.value - release_ns) / 1_000_000 + fanin.HOLD_SECONDS * 1_000 + 1
            )
            self.result_queue.put(("completed", index, result))
        except BaseException as exc:  # noqa: BLE001 - reported by the test
            self.errors.append(exc)

    def join(self) -> None:
        for thread in self.threads:
            thread.join(30)
        assert not self.errors, self.errors


def _request(lane_id: str = "lakebase") -> dict[str, object]:
    return {
        "run_id": RUN_ID,
        "prepared_request_digest": DIGEST,
        "targets": [
            {
                "lane_id": lane_id,
                "database": dict(CLIENT_DATABASE),
                "observer_database": dict(OBSERVER_DATABASE),
            }
        ],
    }


def _traces(output: str, prefix: str) -> list[dict[str, object]]:
    return [
        json.loads(line.removeprefix(prefix))
        for line in output.splitlines()
        if line.startswith(prefix)
    ]


async def _bout(
    monkeypatch: pytest.MonkeyPatch,
    clock: _Clock,
    database: _Database,
    *,
    dwell: float = TALKED_FOR_SECONDS,
    starts_after: float | None = STARTS_AFTER_SECONDS,
    lane_id: str = "lakebase",
    cancelled: asyncio.Event | None = None,
    edition: str = "aws",
) -> tuple[_Pool, dict[str, object] | BaseException]:
    """Stage the lane, let `dwell` seconds pass before its release, and run it to its end or its
    failure, in the harness as `edition`'s runner leaves it. A Lakebase lane is staged at the arm,
    so its dwell is the wait for the bell, at most an armed card's 180 s; a competitor lane is
    staged after the bell, and its dwell is its new Proxy's build."""

    _use_model_clock(monkeypatch, clock)
    _use_database(monkeypatch, database)
    # Over the fake database, as the shims sit over the network in a runner.
    _apply_the_runners_shims(monkeypatch, edition)
    monkeypatch.setattr(fanin, "_progress_callback", lambda value: None)
    pool = _Pool(clock, database, lane_id)
    release_gate = asyncio.Event()

    async def record_release_ns(attempt: int) -> None:
        if attempt == 1:
            pool.first_attempt_release_ns = pool.release_ns.value

    if database.on_attempt is None:
        database.on_attempt = record_release_ns

    async def ring(evidence: object) -> None:
        del evidence
        clock.now += dwell
        if starts_after is not None:
            database.starts_at = clock.now + starts_after
        release_gate.set()

    outcome: dict[str, object] | BaseException
    try:
        outcome = await runner._execute_sharded_fanin(
            _request(lane_id),
            cancelled or asyncio.Event(),
            resident_pool=pool,
            resident_release_gate=release_gate,
            on_resident_prepared=ring,
        )
    except (runner.RunnerContractError, runner.RunnerCancelled, fanin.FanInProtocolError) as exc:
        outcome = exc
    pool.join()
    return pool, outcome


# --------------------------------------------------------------------------- #
# A lane staged long enough to have gone to sleep.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("login", "attempts"),
    [
        # Refused at once, tried again every OBSERVER_RETRY_SECONDS: 62 refusals, then the login.
        ("refused", 63),
        # Silent: the first login runs out its 20 s, the second lands as the compute starts.
        ("silent", 2),
    ],
    ids=["refuses", "does_not_answer"],
)
async def test_a_lane_rung_long_after_its_arm_is_released_once_lakebase_answers(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    login: str,
    attempts: int,
) -> None:
    clock = _Clock()
    database = _Database(clock, login=login)

    pool, outcome = await _bout(monkeypatch, clock, database)

    assert not isinstance(outcome, BaseException), outcome
    assert outcome["barrier_state"] == "COMPLETE"
    assert outcome["lanes"][0]["authenticated_clients"] == fanin.TARGET_CLIENTS_PER_LANE
    released_at = 1_000.0 + TALKED_FOR_SECONDS
    # No worker went before the query answered, and none while its connection was open: all four
    # went together, 31 s after the bell, onto a database that had just answered.
    assert pool.seen_at_release == {
        index: ("released", released_at + STARTS_AFTER_SECONDS, True, 0) for index in WORKERS
    }
    assert len(database.attempts) == attempts
    assert database.log[-3:] == ["query 1 answered", "commit 1", "close 1"]
    assert database.connections[0].statements == ["SELECT current_user"]
    # T0 was stamped at the bell, before the wait, and is the T0 the workers ramp from: the wait
    # is on the lane's clock.
    assert pool.first_attempt_release_ns is not None and pool.first_attempt_release_ns > 0
    assert pool.first_attempt_release_ns == pool.release_ns.value
    output = capsys.readouterr().out
    assert _traces(output, "FANIN_RELEASE_TRACE_JSON:")[0]["ready_to_release_ms"] == 150_000.0
    assert _traces(output, runner.LANE_DATABASE_WAKE_TRACE_PREFIX) == [
        {
            "connection_attempts": attempts,
            "dwell_ms": 150_000.0,
            "lane_id": "lakebase",
            "limit_seconds": 120.0,
            "outcome": "answered",
            "wait_ms": 31_000.0,
        }
    ]
    lines = output.splitlines()
    assert [line.split(":", 1)[0] for line in lines] == [
        "FANIN_PREPARE_TRACE_JSON",
        "FANIN_RELEASE_TRACE_JSON",
        "FANIN_DATABASE_WAKE_TRACE_JSON",
    ]


async def test_the_wake_logs_in_exactly_as_the_lanes_observers_do(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The workers' observer descriptor, trust bundle, TLS mode, login limit and application
    name (`round5_fanin.execute_fanin`), on the direct host as the observer role."""

    clock = _Clock()
    database = _Database(clock, starts_at=0.0)

    _, outcome = await _bout(monkeypatch, clock, database, starts_after=None)

    assert not isinstance(outcome, BaseException), outcome
    [attempt] = database.attempts
    assert attempt["descriptor"] == {
        key: OBSERVER_DATABASE[key] for key in ("host", "port", "dbname", "user", "password")
    }
    assert attempt["descriptor"]["host"] == "lakebase-direct.example.test"
    assert attempt["descriptor"]["user"] == fanin.OBSERVER_ROLE == runner.OBSERVER_ROLE
    assert attempt["trust_bundle_path"] == runner.TRUST_BUNDLE_PATH
    assert attempt["tls_mode"] == fanin.TLS_MODE == "verify-full"
    assert attempt["connect_timeout_seconds"] == fanin.CONNECT_TIMEOUT_SECONDS
    assert attempt["application_name"] == f"{fanin.APP_PREFIX}-{RUN_ID}-lakebase-observer"


async def test_a_lakebase_that_never_answers_fails_the_job_at_the_deadline(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    clock = _Clock()
    database = _Database(clock)

    pool, outcome = await _bout(monkeypatch, clock, database, starts_after=None)

    assert isinstance(outcome, runner.RunnerContractError)
    assert str(outcome) == runner.LANE_DATABASE_WAKE_TIMEOUT_CODE
    assert runner.LANE_DATABASE_WAKE_TIMEOUT_CODE == "lakebase_database_wake_timeout"
    # Every worker saw only the cleanup's cancellation: none was released, none opened a socket.
    assert {seen[0] for seen in pool.seen_at_release.values()} == {"cancelled"}
    assert database.connections == [] and database.open_connections == []
    # A login every OBSERVER_RETRY_SECONDS from the release through the 120 s deadline.
    assert len(database.attempts) == 241
    assert database.attempts[-1]["at"] == 1_000.0 + TALKED_FOR_SECONDS + 120.0
    [trace] = _traces(capsys.readouterr().out, runner.LANE_DATABASE_WAKE_TRACE_PREFIX)
    assert trace["outcome"] == "timeout"
    assert trace["wait_ms"] == 120_000.0
    assert trace["connection_attempts"] == 241


async def test_the_deadline_also_ends_a_login_still_in_flight(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A login the compute never answers is bounded by its own 20 s, so the observer looks at its
    deadline only between logins; the wait's own limit ends one in flight at the deadline. Real
    time here, with the limit made small."""

    monkeypatch.setattr(runner, "LANE_DATABASE_WAKE_TIMEOUT_SECONDS", 0.2)
    clock = _Clock()
    database = _Database(clock)
    started = asyncio.Event()

    async def hang(attempt: int) -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            database.log.append(f"login {attempt} cancelled")
            raise

    database.on_attempt = hang
    _use_database(monkeypatch, database)
    began = time.monotonic()
    with pytest.raises(runner.RunnerContractError, match="^lakebase_database_wake_timeout$"):
        await runner._wake_lane_database(
            _request()["targets"][0],
            run_id=RUN_ID,
            cancelled=asyncio.Event(),
            dwell_seconds=TALKED_FOR_SECONDS,
            released_at=asyncio.get_running_loop().time(),
        )
    assert time.monotonic() - began < 5.0
    assert started.is_set()
    assert database.log == ["login 1 cancelled"]
    assert database.open_connections == []
    [trace] = _traces(capsys.readouterr().out, runner.LANE_DATABASE_WAKE_TRACE_PREFIX)
    assert trace["outcome"] == "timeout" and trace["connection_attempts"] == 1


# --------------------------------------------------------------------------- #
# Lanes the step leaves exactly as they were.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dwell", [0.0, 12.5, 29.999])
async def test_a_lane_rung_within_thirty_seconds_is_released_exactly_as_before(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    dwell: float,
) -> None:
    clock = _Clock()
    database = _Database(clock)

    async def never(*unused: object, **unused_keywords: object) -> None:
        raise AssertionError("a lane rung within 30 s of its arm was woken")

    monkeypatch.setattr(runner, "_wake_lane_database", never)

    pool, outcome = await _bout(monkeypatch, clock, database, dwell=dwell)

    assert not isinstance(outcome, BaseException), outcome
    assert outcome["barrier_state"] == "COMPLETE"
    assert database.attempts == [] and database.connections == []
    # Released at the bell's own instant, with nothing printed between the release trace and it.
    assert {seen[:2] for seen in pool.seen_at_release.values()} == {("released", 1_000.0 + dwell)}
    lines = capsys.readouterr().out.splitlines()
    assert [line.split(":", 1)[0] for line in lines] == [
        "FANIN_PREPARE_TRACE_JSON",
        "FANIN_RELEASE_TRACE_JSON",
    ]


#: A competitor's dwell is its new Proxy's build, after the bell: seconds to the 25 minutes its
#: hostname may take (round5_fanin.PROXY_ENDPOINT_RESOLVE_TIMEOUT_SECONDS).
@pytest.mark.parametrize("dwell", [0.0, 29.999, 30.0, TALKED_FOR_SECONDS, 660.0, 1_500.0])
async def test_the_competitor_lane_is_never_given_the_step(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    dwell: float,
) -> None:
    """Its pooled path is verified end to end on its own clock before its release."""

    clock = _Clock()
    database = _Database(clock)

    pool, outcome = await _bout(monkeypatch, clock, database, dwell=dwell, lane_id="competitor")

    assert not isinstance(outcome, BaseException), outcome
    assert outcome["barrier_state"] == "COMPLETE"
    assert database.attempts == []
    assert {seen[:2] for seen in pool.seen_at_release.values()} == {("released", 1_000.0 + dwell)}
    assert _traces(capsys.readouterr().out, runner.LANE_DATABASE_WAKE_TRACE_PREFIX) == []


def test_only_a_lakebase_lane_staged_thirty_seconds_or_more_is_woken() -> None:
    lakebase = _request("lakebase")
    competitor = _request("competitor")
    assert runner._lane_database_to_wake(lakebase, 29.999) is None
    assert runner._lane_database_to_wake(lakebase, 30.0) is lakebase["targets"][0]
    # About the longest a Lakebase lane sits staged: an armed card clears 180 s after its arm
    # (the manager's ANTI_DEMO_ARM_TTL_SECONDS, by default).
    assert runner._lane_database_to_wake(lakebase, 180.0) is lakebase["targets"][0]
    assert runner._lane_database_to_wake(competitor, 1_500.0) is None
    assert runner._lane_database_to_wake({"targets": "not a list"}, 180.0) is None
    assert runner._lane_database_to_wake({}, 180.0) is None


# --------------------------------------------------------------------------- #
# A towel during the wait.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("during", ["between_logins", "a_login", "the_query"])
async def test_a_towel_during_the_wait_ends_it_at_once_on_the_cancelled_path(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    during: str,
) -> None:
    clock = _Clock()
    cancelled = asyncio.Event()
    database = _Database(clock, queries=["hang"] if during == "the_query" else [])

    async def towel_at_the_fifth_login(attempt: int) -> None:
        if attempt < 5:
            return
        if during == "the_query":
            database.starts_at = clock.now
            return
        cancelled.set()
        if during == "a_login":
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                database.log.append(f"login {attempt} cancelled")
                raise

    database.on_attempt = towel_at_the_fifth_login
    database.on_hang = cancelled.set
    began = time.monotonic()

    pool, outcome = await _bout(
        monkeypatch, clock, database, starts_after=None, cancelled=cancelled
    )

    assert time.monotonic() - began < 10.0
    assert isinstance(outcome, runner.RunnerCancelled)
    assert str(outcome) == "fanin_cancelled"
    assert {seen[0] for seen in pool.seen_at_release.values()} == {"cancelled"}
    assert database.open_connections == []
    if during == "a_login":
        assert database.log[-1] == "login 5 cancelled"
        assert database.connections == []
    if during == "the_query":
        # Its connection was closed before the query was cancelled, so psycopg cannot wait on a
        # server that has stopped answering.
        assert database.log[-2:] == ["close 1", "query 1 cancelled, connection closed"]
    [trace] = _traces(capsys.readouterr().out, runner.LANE_DATABASE_WAKE_TRACE_PREFIX)
    assert trace["outcome"] == "cancelled"
    assert trace["connection_attempts"] == len(database.attempts)
    if during == "between_logins":
        # The model clock's pauses take no real time, so each of the loop's few turns between the
        # towel and the wait's cancellation runs one more refused login; really they are 0.5 s
        # apart, and no more than one would start.
        assert 5 <= len(database.attempts) <= 8
    else:
        assert len(database.attempts) == 5


# --------------------------------------------------------------------------- #
# Queries that fail or do not answer.
# --------------------------------------------------------------------------- #
async def test_a_query_cut_as_the_server_goes_away_is_asked_again_on_a_new_connection(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    clock = _Clock()
    shutdown = psycopg.errors.AdminShutdown("terminating connection due to administrator command")
    database = _Database(clock, starts_at=0.0, queries=[shutdown, "answer"])

    pool, outcome = await _bout(monkeypatch, clock, database, starts_after=None)

    assert not isinstance(outcome, BaseException), outcome
    assert database.log == [
        "login 1",
        "query 1 failed",
        "close 1",
        "login 2",
        "query 2 answered",
        "commit 2",
        "close 2",
    ]
    assert {seen[0] for seen in pool.seen_at_release.values()} == {"released"}
    [trace] = _traces(capsys.readouterr().out, runner.LANE_DATABASE_WAKE_TRACE_PREFIX)
    assert (trace["outcome"], trace["connection_attempts"]) == ("answered", 2)


async def test_a_query_that_does_not_answer_in_its_bound_is_asked_again_on_a_new_connection(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(runner, "LANE_DATABASE_WAKE_QUERY_SECONDS", 0.01)
    clock = _Clock()
    database = _Database(clock, starts_at=0.0, queries=["hang", "answer"])

    pool, outcome = await _bout(monkeypatch, clock, database, starts_after=None)

    assert not isinstance(outcome, BaseException), outcome
    assert database.log == [
        "login 1",
        "close 1",
        "query 1 cancelled, connection closed",
        "login 2",
        "query 2 answered",
        "commit 2",
        "close 2",
    ]
    assert {seen[0] for seen in pool.seen_at_release.values()} == {"released"}
    [trace] = _traces(capsys.readouterr().out, runner.LANE_DATABASE_WAKE_TRACE_PREFIX)
    assert (trace["outcome"], trace["connection_attempts"]) == ("answered", 2)
    assert trace["wait_ms"] == fanin.CONNECT_TIMEOUT_SECONDS * 1_000


@pytest.mark.parametrize(
    "error",
    [
        psycopg.errors.lookup("XX000")("internal error"),
        psycopg.errors.lookup("53300")("too many connections for role"),
    ],
    ids=["internal_error", "operational_but_not_a_shutdown"],
)
async def test_a_query_refused_for_another_reason_fails_the_job_at_once(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    error: BaseException,
) -> None:
    clock = _Clock()
    database = _Database(clock, starts_at=0.0, queries=[error])

    pool, outcome = await _bout(monkeypatch, clock, database, starts_after=None)

    assert isinstance(outcome, runner.RunnerContractError)
    assert str(outcome) == runner.LANE_DATABASE_WAKE_FAILED_CODE == "lakebase_database_wake_failed"
    assert database.log == ["login 1", "query 1 failed", "close 1"]
    assert {seen[0] for seen in pool.seen_at_release.values()} == {"cancelled"}
    [trace] = _traces(capsys.readouterr().out, runner.LANE_DATABASE_WAKE_TRACE_PREFIX)
    assert (trace["outcome"], trace["connection_attempts"]) == ("failed", 1)


# --------------------------------------------------------------------------- #
# The Azure and Google runners run this same harness beside shims of their own.
# --------------------------------------------------------------------------- #
def _quiet(line: str) -> None:
    """The shims' journal, unread here."""

    del line


def _apply_the_runners_shims(monkeypatch: pytest.MonkeyPatch, edition: str) -> None:
    """The harness as each edition's runner leaves it in the process that releases a lane's
    workers, the resident agent's: AWS's as sealed, and Azure's and Google's with what their
    `main()` applies there, in its order. Everything a shim replaces is put back after the test."""

    from tests.test_azure_runner import azure_runner
    from tests.test_gcp_runner import gcp_runner

    for module, name in (
        (runner, "psycopg"),
        (runner, "connect_runner_database"),
        (runner, "_load_baseline_database"),
        (runner, "_database_config"),
        (runner, "_write_resident_event"),
        (runner, "_last_resident_event_sequence"),
        (runner, "_resident_event_disposition"),
        (runner, "LANE_DATABASE_WAKE_AFTER_DWELL_SECONDS"),
        (fanin, "connect_runner_database"),
        (fanin, "RETRYABLE_CONNECT_CODES"),
        (fanin.PostgresClient, "_start_tls"),
        (fanin.PostgresClient, "_authentication_inner"),
        (fanin.PostgresClient, "_handle_message"),
        (fanin.PostgresClient, "connection_lost"),
        (fanin.LaneRuntime, "record_connection_diagnostic"),
    ):
        monkeypatch.setattr(module, name, getattr(module, name))
    if edition == "azure":
        azure_runner.point_bouts_at_the_pooler(runner, 6432)
        azure_runner.time_the_control_plane(runner, report=_quiet)
        azure_runner.retry_control_plane_connects(runner, report=_quiet)
        azure_runner.journal_held_client_losses(fanin, report=_quiet)
        assert isinstance(runner.psycopg, azure_runner._RetryingPsycopg)
    elif edition == "gcp":
        gcp_runner.point_bouts_at_the_pooler(runner, 6432)
        gcp_runner.time_the_control_plane(runner, report=_quiet)
        gcp_runner.retry_control_plane_connects(runner, report=_quiet)
        gcp_runner.keep_control_plane_connections(runner, report=_quiet)
        gcp_runner.switch_off_the_lakebase_wake(runner)
        gcp_runner.require_tls_for(runner, fanin, {"192.0.2.10"}, report=_quiet)
        gcp_runner.journal_held_client_losses(fanin, report=_quiet)
        gcp_runner.retry_internal_error_logins(fanin)
        gcp_runner.journal_internal_error_logins(fanin, report=_quiet)
        gcp_runner.retry_timed_out_logins(fanin)
        gcp_runner.journal_timed_out_logins(fanin, report=_quiet)
        assert isinstance(runner.psycopg, gcp_runner._RetryingPsycopg)
    else:
        assert edition == "aws"


@pytest.mark.parametrize("edition", ["aws", "azure"])
async def test_a_lane_rung_late_still_waits_for_lakebase_on_aws_and_azure(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    edition: str,
) -> None:
    """Both keep the step. In Azure's runner the harness's `psycopg` is the shim's stand-in, and
    through it a shutdown is still told from another error; the login keeps verify-full."""

    clock = _Clock()
    shutdown = psycopg.errors.AdminShutdown("terminating connection due to administrator command")
    database = _Database(clock, queries=[shutdown, "answer"])

    pool, outcome = await _bout(monkeypatch, clock, database, edition=edition)

    assert not isinstance(outcome, BaseException), outcome
    assert outcome["barrier_state"] == "COMPLETE"
    released_at = 1_000.0 + TALKED_FOR_SECONDS
    assert pool.seen_at_release == {
        index: ("released", released_at + STARTS_AFTER_SECONDS, True, 0) for index in WORKERS
    }
    logins = {(attempt["tls_mode"], attempt["trust_bundle_path"]) for attempt in database.attempts}
    assert logins == {("verify-full", runner.TRUST_BUNDLE_PATH)}
    assert database.log[-7:] == [
        "login 1",
        "query 1 failed",
        "close 1",
        "login 2",
        "query 2 answered",
        "commit 2",
        "close 2",
    ]
    [trace] = _traces(capsys.readouterr().out, runner.LANE_DATABASE_WAKE_TRACE_PREFIX)
    # 62 refusals a half second apart, the login the shutdown cut, and the one that answered.
    assert (trace["outcome"], trace["connection_attempts"], trace["wait_ms"]) == (
        "answered",
        64,
        31_000.0,
    )


async def test_google_switches_the_wait_off_and_releases_a_late_lane_as_before(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Google's App holds the endpoint awake from the arm (server/gcp_round5_pool.LakebaseWake),
    so its runner switches the step off: a lane rung 150 s after its arm opens no connection and
    is released at the bell's own instant, with nothing printed between, as before the step."""

    clock = _Clock()
    database = _Database(clock)

    pool, outcome = await _bout(monkeypatch, clock, database, edition="gcp")

    assert not isinstance(outcome, BaseException), outcome
    assert outcome["barrier_state"] == "COMPLETE"
    assert runner.LANE_DATABASE_WAKE_AFTER_DWELL_SECONDS == math.inf
    assert database.attempts == [] and database.connections == []
    assert {seen[:2] for seen in pool.seen_at_release.values()} == {
        ("released", 1_000.0 + TALKED_FOR_SECONDS)
    }
    lines = capsys.readouterr().out.splitlines()
    assert [line.split(":", 1)[0] for line in lines] == [
        "FANIN_PREPARE_TRACE_JSON",
        "FANIN_RELEASE_TRACE_JSON",
    ]


# --------------------------------------------------------------------------- #
# The numbers, and what this change leaves alone.
# --------------------------------------------------------------------------- #
def test_the_step_starts_inside_the_installers_scale_to_zero_timeout() -> None:
    """A lane released sooner than the step's threshold cannot have found its compute asleep:
    its observers' last query is older than its dwell by no more than the hostname lookup."""

    assert LAKEBASE_SUSPEND_SECONDS == 60
    assert runner.LANE_DATABASE_WAKE_AFTER_DWELL_SECONDS < LAKEBASE_SUSPEND_SECONDS, (
        "runner/connection_spike_runner.py LANE_DATABASE_WAKE_AFTER_DWELL_SECONDS "
        f"({runner.LANE_DATABASE_WAKE_AFTER_DWELL_SECONDS:g} s) must stay below the installer's "
        f"LAKEBASE_SUSPEND_SECONDS ({LAKEBASE_SUSPEND_SECONDS} s), or a lane released between the "
        "two meets a suspended compute without waking it first"
    )


def test_the_wake_gets_the_patience_of_the_arm_and_leaves_the_run_budget_room() -> None:
    assert runner.LANE_DATABASE_WAKE_TIMEOUT_SECONDS == fanin.OBSERVER_READY_TIMEOUT_SECONDS == 120
    assert runner.LANE_DATABASE_WAKE_QUERY_SECONDS == fanin.CONNECT_TIMEOUT_SECONDS == 20
    # The wait comes out of the scored run budget, which the server's result wait outlasts.
    assert (
        runner.LANE_DATABASE_WAKE_TIMEOUT_SECONDS
        < runner.FANIN_WORKER_RUN_TIMEOUT_SECONDS
        < round5_control.ROUND5_RESIDENT_DEADLINE_SECONDS
    )


def test_the_wake_codes_survive_the_resident_agents_and_the_servers_filters() -> None:
    for code in (runner.LANE_DATABASE_WAKE_TIMEOUT_CODE, runner.LANE_DATABASE_WAKE_FAILED_CODE):
        # `_resident_agent` replaces a longer code, or one with any other character, with
        # `resident_runner_failed`; the server reads it through `_RUNNER_CODE`.
        assert len(code) <= 64 and code.replace("_", "").isalnum(), code
        assert round5_control._RUNNER_CODE.fullmatch(code), code
    assert runner.LANE_DATABASE_WAKE_TRACE_PREFIX == "FANIN_DATABASE_WAKE_TRACE_JSON:"
    # A line of the parent's own: none of the prefixes the server reads a runner's output by.
    read_by_the_server = ("PROGRESS_JSON:", "JOB_RESULT:", "JOB_STATUS:", "RUNNER_ERROR:")
    for prefix in (*read_by_the_server, "SETUP_RESULT:"):
        assert not runner.LANE_DATABASE_WAKE_TRACE_PREFIX.startswith(prefix)


def test_the_fanin_the_arm_seals_and_its_retried_logins_are_unchanged() -> None:
    """The step is the parent's alone: `round5_fanin.py` is byte for byte the file the arm seals
    the four digests of, and a login that times out stays terminal on AWS and Azure."""

    assert fanin.generator_sha256() == SEALED_HARNESS_SHA256["round5_fanin.py"]
    source = (Path(fanin.__file__)).read_text(encoding="utf-8")
    [assignment] = [
        node
        for node in ast.parse(source).body
        if isinstance(node, ast.Assign)
        and [getattr(target, "id", None) for target in node.targets] == ["RETRYABLE_CONNECT_CODES"]
    ]
    written = frozenset(ast.literal_eval(assignment.value.args[0]))
    assert written == SEALED_RETRYABLE_CODES == fanin.RETRYABLE_CONNECT_CODES
    assert "connect_timeout" not in written


# --------------------------------------------------------------------------- #
# The resident agent keeps beating and listening while the wake waits.
# --------------------------------------------------------------------------- #
async def test_the_resident_agent_beats_and_takes_a_cancel_while_the_wake_waits(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """The wait is inside the job's task, not the control loop: heartbeats go on, and the
    towel's CANCEL reaches the wait through the job's cancellation event."""

    from server.round5_control import Round5ControlBinding, Round5ControlEvent, Round5ControlKind
    from tests import test_round5_resident_revocation as resident

    plane = resident._FakeControlPlane()
    preload, request = resident._preload_event(
        lane_id="lakebase", token="attempt-A", job_id="a" * 64
    )
    job_id = "c" * 64
    claimed = Round5ControlBinding(
        **{
            **preload.binding.wire_value(),
            "job_id": job_id,
            "claim_id": "claim-one",
            "bout_id": "bout-one",
            "bell_id": "bell-one",
            "fence": 1,
            "runner_process_boot_id": "process-" + "0" * 32,
        }
    )
    stage = Round5ControlEvent.create(
        binding=claimed, sequence=1, kind=Round5ControlKind.STAGE, payload={"request": request}
    )
    release = Round5ControlEvent.create(
        binding=claimed, sequence=2, kind=Round5ControlKind.RELEASE
    )
    cancel = Round5ControlEvent.create(binding=claimed, sequence=3, kind=Round5ControlKind.CANCEL)
    # The CANCEL is dispatched only as it is delivered (its hook below): one dispatched already
    # would make the RELEASE read as cancelled, which is a different path.
    for event in (preload, stage, release):
        plane.dispatch(event)
    plane.make_current("attempt-A")

    prepared = threading.Event()
    waking = threading.Event()
    database = _Database(_Clock())

    async def refuse_and_signal(attempt: int) -> None:
        if attempt >= 3:
            waking.set()

    database.on_attempt = refuse_and_signal
    _use_database(monkeypatch, database)
    # Real time here, so the refused logins are tried again a millisecond apart.
    monkeypatch.setattr(fanin, "OBSERVER_RETRY_SECONDS", 0.001)
    target = _request()["targets"][0]

    async def execute(
        _request: object,
        _targets: object,
        cancelled: asyncio.Event,
        *,
        resident_pool: object = None,
        resident_release_gate: asyncio.Event | None = None,
        on_resident_prepared: Any = None,
    ) -> dict[str, object]:
        """The job's task as `_execute_sharded_fanin` runs it, cut down to the wake."""

        del _request, _targets, resident_pool
        assert resident_release_gate is not None and on_resident_prepared is not None
        await on_resident_prepared(resident.PREPARE_EVIDENCE)
        prepared.set()
        await resident_release_gate.wait()
        await runner._wake_lane_database(
            target,
            run_id=job_id,
            cancelled=cancelled,
            dwell_seconds=TALKED_FOR_SECONDS,
            released_at=asyncio.get_running_loop().time(),
        )
        raise AssertionError("the wake reported an answer from a database that never answers")

    monkeypatch.setattr(runner, "_execute_fanin_request", execute)
    monkeypatch.setattr(runner, "_decode_fanin_request", lambda _encoded: (job_id, (), "", request))
    sqs = resident._FakeSqs(
        [
            [{"Body": preload.encoded_body(), "ReceiptHandle": "preload"}],
            [{"Body": stage.encoded_body(), "ReceiptHandle": "stage"}],
            [{"Body": release.encoded_body(), "ReceiptHandle": "release"}],
            *([[]] * 4),
            [{"Body": cancel.encoded_body(), "ReceiptHandle": "cancel"}],
            *([[]] * 20),
        ],
        hooks=[
            None,
            None,
            # The RELEASE only once the job has said PREPARED, as the App sends it.
            lambda: prepared.wait(10),
            # The empty receives (each one a heartbeat) only once the wake is logging in.
            lambda: waking.wait(10),
            None,
            None,
            None,
            lambda: plane.dispatch(cancel),
            # Time for the job's task to end and the agent to settle it: it polls its run every
            # 10 ms, and an empty receive here takes well under that.
            *([lambda: time.sleep(0.02)] * 20),
        ],
    )
    real_monotonic = time.monotonic
    resident._install_fakes(monkeypatch, tmp_path, plane, sqs)
    # `_install_fakes` leaps the process's monotonic clock so a heartbeat is due on every receive.
    # That clock is the event loop's too, and the wake's deadline reads the loop's, so here the
    # leaping clock is the runner's alone.
    monkeypatch.setattr(time, "monotonic", real_monotonic)
    leaps = {"value": 0.0}

    class RunnersTime:
        def __getattr__(self, name: str) -> object:
            return getattr(time, name)

        def monotonic(self) -> float:
            leaps["value"] += 5.0
            return leaps["value"]

    monkeypatch.setattr(runner, "time", RunnersTime())
    try:
        await asyncio.wait_for(
            runner._resident_agent(
                lane_id="lakebase",
                generation=resident.GENERATION,
                queue_url="q",
                control_secret_arn="arn",
            ),
            timeout=30,
        )
    except resident._StopLoop:
        pass

    events = [event for event in plane.events if event["job"] == job_id]
    kinds = [event["kind"] for event in events]
    observed = next(
        index
        for index, event in enumerate(events)
        if event["kind"] == "progress"
        and event["payload"].get("milestone") == "runner_observed_release"
    )
    failed = kinds.index("failed")
    # The release was observed at once, the agent went on beating while the wake waited, and the
    # towel ended the job on the cancelled path.
    assert kinds[observed + 1 : failed].count("heartbeat") >= 3, kinds
    assert events[failed]["payload"] == {"code": "fanin_cancelled"}
    assert kinds[failed:] == ["failed", "settled"]
    assert events[-1]["payload"] == {"state": "failed", "code": "fanin_cancelled"}
    assert {"release", "cancel"} <= set(sqs.deleted)
    assert len(database.attempts) >= 3 and database.connections == []


# --------------------------------------------------------------------------- #
# A real socket: what a towel or the deadline leaves behind when a login is in flight.
# --------------------------------------------------------------------------- #
class _SilentListener:
    """Accepts one connection and never answers it, as a compute still starting does."""

    def __init__(self) -> None:
        self.server = socket.socket()
        self.server.bind(("127.0.0.1", 0))
        self.server.listen(1)
        self.port = self.server.getsockname()[1]
        self.accepted = threading.Event()
        self.closed_by_client = threading.Event()
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self) -> None:
        connection, _ = self.server.accept()
        self.accepted.set()
        connection.settimeout(30)
        try:
            while connection.recv(4096):
                pass
        except OSError:
            pass
        self.closed_by_client.set()
        connection.close()
        self.server.close()


@pytest.mark.parametrize("ended_by", ["towel", "deadline"])
async def test_a_login_in_flight_when_the_wait_ends_has_closed_its_socket_on_return(
    monkeypatch: pytest.MonkeyPatch,
    ended_by: str,
) -> None:
    """The real connection path, psycopg's own, to a socket that never answers. The collector is
    off, so what closes it is the step letting go of the cancelled login before it returns."""

    listener = _SilentListener()
    if ended_by == "deadline":
        monkeypatch.setattr(runner, "LANE_DATABASE_WAKE_TIMEOUT_SECONDS", 0.3)
    cancelled = asyncio.Event()
    target = {
        "lane_id": "lakebase",
        "observer_database": {**OBSERVER_DATABASE, "host": "127.0.0.1", "port": listener.port},
    }

    async def towel() -> None:
        assert await asyncio.to_thread(listener.accepted.wait, 10)
        if ended_by == "towel":
            await asyncio.sleep(0.1)
            cancelled.set()

    raised = runner.RunnerCancelled if ended_by == "towel" else runner.RunnerContractError
    collecting = gc.isenabled()
    gc.disable()
    towel_task = asyncio.create_task(towel())
    try:
        with pytest.raises(raised):
            await asyncio.wait_for(
                runner._wake_lane_database(
                    target,
                    run_id=RUN_ID,
                    cancelled=cancelled,
                    dwell_seconds=TALKED_FOR_SECONDS,
                    released_at=asyncio.get_running_loop().time(),
                ),
                timeout=10,
            )
        # A blocking wait, so the loop cannot turn: the socket had already gone on return.
        assert listener.closed_by_client.wait(1.0)
    finally:
        towel_task.cancel()
        await asyncio.gather(towel_task, return_exceptions=True)
        if collecting:
            gc.enable()
