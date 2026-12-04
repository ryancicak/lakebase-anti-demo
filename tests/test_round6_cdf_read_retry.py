"""Round 6's two change feed reads ride out a transient platform answer, and nothing else.

Lakebase's control plane once answered a Round 6 Prepare's change feed status read with an HTTP
500 that said to try again later, and the Databricks SDK does not retry a 500. These drive the
real adapter over a workspace whose two reads are scripted per test, with every pause recorded
instead of slept.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import (
    BadRequest,
    DatabricksError,
    DataLoss,
    DeadlineExceeded,
    InternalError,
    NotFound,
    PermissionDenied,
    ResourceExhausted,
    TemporarilyUnavailable,
    TooManyRequests,
    Unknown,
)

from server.live_orders import LiveOrdersLiveAdapter, LiveOrdersLiveConfig, NativeCdfStatus
from server.manager import operator_diagnosis
from server.round6_race_live import LakebaseFeedLane
from tests.test_live_orders import contract
from tests.test_round6_lifecycle import uc_baseline_row
from tests.test_round6_race import BASELINE
from tests.test_round6_race_live import Statements, _quiet

SEALED = contract()
SYNCED = datetime(2026, 12, 3, 23, 14, tzinfo=UTC)
TRY_AGAIN = (
    "The request could not be processed. Please try again later and contact Databricks if the "
    "problem persists."
)


def platform_error(
    kind: type[DatabricksError], code: str, message: str = TRY_AGAIN, *, trace: int = 1
) -> DatabricksError:
    """An SDK error built the way the SDK's mapper builds one from a response body."""

    return kind(message=f"{message} [TraceId: 00-test-{trace}]", error_code=code, details=None)


def live_config() -> LiveOrdersLiveConfig:
    """The adapter's configuration for the sealed contract of ``tests/test_live_orders.py``."""

    return LiveOrdersLiveConfig(
        profile="test",
        warehouse_id="warehouse",
        setup_principal="setup",
        app_service_principal_client_id="app",
        endpoint_name="endpoint",
        database_resource_name=SEALED.database_resource_name,
        postgres_database=SEALED.postgres_database,
        source_schema=SEALED.source_schema,
        source_table=SEALED.source_table,
        cdf_config_name=SEALED.cdf_config_name,
        cdf_status_name=SEALED.cdf_status_name,
        destination_table_full_name=SEALED.history_table,
    )


def config_answer() -> dict[str, str]:
    """The sealed CDF config, as ``get_cdf_config`` returns it."""

    catalog, schema, _table = SEALED.history_table.split(".")
    return {
        "name": SEALED.cdf_config_name,
        "catalog": catalog,
        "schema": schema,
        "postgres_schema": SEALED.source_schema,
    }


def status_answer() -> dict[str, str]:
    """The sealed table's CDF status, streaming, as ``get_cdf_status`` returns it."""

    return {
        "name": SEALED.cdf_status_name,
        "postgres_table": SEALED.source_table,
        "uc_table": SEALED.history_table,
        "state": "CDF_STATE_STREAMING",
        "committed_lsn": "0/1A2B3C4",
        "last_sync_time": SYNCED.isoformat(),
    }


class ScriptedRead:
    """One of the SDK's two reads, answering from a script whose last step repeats.

    A step that is an exception is raised; anything else is returned. With ``meet``, the first
    call waits there until the other read's first call has arrived as well.
    """

    def __init__(self, *steps: object, meet: threading.Barrier | None = None) -> None:
        self.steps = list(steps)
        self.meet = meet
        self.calls: list[str] = []

    def __call__(self, name: str) -> object:
        self.calls.append(name)
        if self.meet is not None and len(self.calls) == 1:
            self.meet.wait()
        step = self.steps.pop(0) if len(self.steps) > 1 else self.steps[0]
        if isinstance(step, BaseException):
            raise step
        return step


class Pauses:
    """The adapter's sleep, recorded instead of slept."""

    def __init__(self) -> None:
        self.seconds: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.seconds.append(seconds)


class HeldPause(Pauses):
    """A pause that lasts until it is cancelled, and says when it has begun."""

    def __init__(self) -> None:
        super().__init__()
        self.begun = asyncio.Event()

    async def __call__(self, seconds: float) -> None:
        await super().__call__(seconds)
        self.begun.set()
        await asyncio.Event().wait()


def adapter_over(
    config: ScriptedRead, status: ScriptedRead, sleep: Pauses
) -> LiveOrdersLiveAdapter:
    workspace = SimpleNamespace(
        postgres=SimpleNamespace(get_cdf_config=config, get_cdf_status=status)
    )
    return LiveOrdersLiveAdapter(live_config(), workspace=workspace, sleep=sleep)


async def untroubled() -> NativeCdfStatus:
    """What an inspection returns when neither read fails: one call each and no pause."""

    config, status, pauses = ScriptedRead(config_answer()), ScriptedRead(status_answer()), Pauses()
    feed = await adapter_over(config, status, pauses).inspect_feed()
    assert (len(config.calls), len(status.calls), pauses.seconds) == (1, 1, [])
    return feed


def retried_line(read: str, attempt: int, error: BaseException) -> str:
    return (
        f"round6_cdf_read_retried read={read} attempt={attempt} of 3 "
        f"error={type(error).__name__}: {error}"
    )


@pytest.fixture
def retried(caplog: pytest.LogCaptureFixture):
    """The adapter's log lines, each of which must be a WARNING."""

    caplog.set_level(logging.WARNING, logger="server.live_orders")

    def lines() -> list[str]:
        records = [record for record in caplog.records if record.name == "server.live_orders"]
        assert all(record.levelno == logging.WARNING for record in records), records
        return [record.getMessage() for record in records]

    return lines


async def test_a_status_read_answered_once_with_a_500_is_asked_again(retried) -> None:
    expected = await untroubled()
    failure = platform_error(InternalError, "INTERNAL_ERROR")
    status, pauses = ScriptedRead(failure, status_answer()), Pauses()

    feed = await adapter_over(ScriptedRead(config_answer()), status, pauses).inspect_feed()

    assert feed == expected
    assert status.calls == [SEALED.cdf_status_name] * 2
    assert pauses.seconds == [1.0]
    assert retried() == [retried_line("get_cdf_status", 1, failure)]


async def test_a_config_read_answered_once_with_a_500_is_asked_again(retried) -> None:
    expected = await untroubled()
    failure = platform_error(InternalError, "INTERNAL_ERROR")
    config, pauses = ScriptedRead(failure, config_answer()), Pauses()

    feed = await adapter_over(config, ScriptedRead(status_answer()), pauses).inspect_feed()

    assert feed == expected
    assert config.calls == [SEALED.cdf_config_name] * 2
    assert pauses.seconds == [1.0]
    assert retried() == [retried_line("get_cdf_config", 1, failure)]


async def test_a_status_read_failing_three_times_raises_the_third_failure_as_it_came(
    retried,
) -> None:
    failures = [platform_error(InternalError, "INTERNAL_ERROR", trace=n) for n in (1, 2, 3)]
    status, pauses = ScriptedRead(*failures), Pauses()

    with pytest.raises(InternalError) as raised:
        await adapter_over(ScriptedRead(config_answer()), status, pauses).inspect_feed()

    assert raised.value is failures[2]
    assert len(status.calls) == 3
    assert pauses.seconds == [1.0, 2.0]
    assert retried() == [
        retried_line("get_cdf_status", 1, failures[0]),
        retried_line("get_cdf_status", 2, failures[1]),
    ]
    # The arm's diagnosis line reads as it does for a single failure: nothing is chained to it.
    assert operator_diagnosis(raised.value) == f"InternalError: {failures[2]}"


@pytest.mark.parametrize(
    ("kind", "code"),
    [
        (TemporarilyUnavailable, "TEMPORARILY_UNAVAILABLE"),
        (DeadlineExceeded, "DEADLINE_EXCEEDED"),
    ],
    ids=["TemporarilyUnavailable", "DeadlineExceeded"],
)
async def test_a_503_or_a_504_is_ridden_out_like_a_500(retried, kind, code) -> None:
    expected = await untroubled()
    failure = platform_error(kind, code)
    status, pauses = ScriptedRead(failure, status_answer()), Pauses()

    feed = await adapter_over(ScriptedRead(config_answer()), status, pauses).inspect_feed()

    assert feed == expected
    assert len(status.calls) == 2
    assert pauses.seconds == [1.0]
    assert retried() == [retried_line("get_cdf_status", 1, failure)]


@pytest.mark.parametrize(
    ("kind", "code"),
    [
        (NotFound, "NOT_FOUND"),
        (PermissionDenied, "PERMISSION_DENIED"),
        (BadRequest, "BAD_REQUEST"),
        (TooManyRequests, "TOO_MANY_REQUESTS"),
        (ResourceExhausted, "RESOURCE_EXHAUSTED"),
        # Kinds of `InternalError` that the SDK picks by error code: not one of the three.
        (Unknown, "UNKNOWN"),
        (DataLoss, "DATA_LOSS"),
        (RuntimeError, None),
    ],
    ids=lambda value: value.__name__ if isinstance(value, type) else None,
)
async def test_any_other_failure_is_raised_at_once_and_never_asked_again(
    retried, kind, code
) -> None:
    failure = kind("not the platform's answer") if code is None else platform_error(kind, code)
    status, pauses = ScriptedRead(failure, status_answer()), Pauses()

    with pytest.raises(kind) as raised:
        await adapter_over(ScriptedRead(config_answer()), status, pauses).inspect_feed()

    assert raised.value is failure
    assert len(status.calls) == 1
    assert pauses.seconds == []
    assert retried() == []


async def test_both_reads_ride_out_their_own_500_and_were_asked_at_once(retried) -> None:
    expected = await untroubled()
    # Each read's first call waits here for the other's, so both pass only if both are asked
    # at once; asked one after the other, the first breaks the barrier and the inspection fails.
    in_flight = threading.Barrier(2, timeout=5)
    config_failure = platform_error(InternalError, "INTERNAL_ERROR", trace=1)
    status_failure = platform_error(InternalError, "INTERNAL_ERROR", trace=2)
    config = ScriptedRead(config_failure, config_answer(), meet=in_flight)
    status = ScriptedRead(status_failure, status_answer(), meet=in_flight)
    pauses = Pauses()

    feed = await adapter_over(config, status, pauses).inspect_feed()

    assert feed == expected
    assert (len(config.calls), len(status.calls)) == (2, 2)
    assert pauses.seconds == [1.0, 1.0]
    assert sorted(retried()) == sorted(
        [
            retried_line("get_cdf_config", 1, config_failure),
            retried_line("get_cdf_status", 1, status_failure),
        ]
    )


async def test_cancelled_in_the_pause_the_inspection_ends_and_asks_nothing_more() -> None:
    config = ScriptedRead(config_answer())
    status = ScriptedRead(platform_error(InternalError, "INTERNAL_ERROR"), status_answer())
    pause = HeldPause()
    inspection = asyncio.create_task(adapter_over(config, status, pause).inspect_feed())
    begun = asyncio.create_task(pause.begun.wait())
    try:
        done, _ = await asyncio.wait(
            {inspection, begun}, timeout=5, return_when=asyncio.FIRST_COMPLETED
        )
        if inspection in done:
            # It answered or failed without pausing; awaiting it shows which.
            await inspection
        assert begun in done, "the failed read was never paused"

        inspection.cancel()
        with pytest.raises(asyncio.CancelledError):
            await inspection
    finally:
        begun.cancel()
        inspection.cancel()

    assert pause.seconds == [1.0]
    assert status.calls == [SEALED.cdf_status_name]
    assert config.calls == [SEALED.cdf_config_name]


def lakebase_lane(status: ScriptedRead, pauses: Pauses) -> tuple[LakebaseFeedLane, Statements]:
    """The real Lakebase lane over the real adapter, with the exact baseline in its history."""

    adapter = adapter_over(ScriptedRead(config_answer()), status, pauses)
    history = Statements([uc_baseline_row(_pg_lsn="7")])
    adapter._statements = history  # type: ignore[assignment]
    return LakebaseFeedLane(adapter, BASELINE), history


async def test_prepare_confirms_the_feed_at_rest_through_one_500_on_its_status_read(
    retried,
) -> None:
    failure = platform_error(InternalError, "INTERNAL_ERROR")
    status, pauses = ScriptedRead(failure, status_answer()), Pauses()
    lane, history = lakebase_lane(status, pauses)

    await lane.confirm_parked(_quiet)

    assert len(status.calls) == 2
    assert pauses.seconds == [1.0]
    # Past the feed, Prepare went on to find the baseline in the history table.
    assert len(history.calls) == 1
    assert retried() == [retried_line("get_cdf_status", 1, failure)]


async def test_prepare_fails_on_the_sdk_error_when_the_status_read_fails_three_times() -> None:
    failures = [platform_error(InternalError, "INTERNAL_ERROR", trace=n) for n in (1, 2, 3)]
    status, pauses = ScriptedRead(*failures), Pauses()
    lane, history = lakebase_lane(status, pauses)

    with pytest.raises(InternalError) as raised:
        await lane.confirm_parked(_quiet)

    assert raised.value is failures[2]
    assert len(status.calls) == 3
    assert pauses.seconds == [1.0, 2.0]
    assert history.calls == []
