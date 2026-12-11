"""`/readyz` answers within a bounded wait, whatever its three reads do.

FINDINGS 71: on the live GCP installation `/readyz` went unanswered for three minutes while the
App served everything else. It awaited its three reads with no upper bound, and every poll that
arrived during a slow refresh started a refresh of its own. These pin the bound, the single flight
and the two warnings on `server.readiness_reads.BoundedRead` itself, and then through the app with
the real lifecycle reads held inside their network call.
"""

from __future__ import annotations

import asyncio
import gc
import logging
import threading
import weakref
from collections.abc import Awaitable
from types import SimpleNamespace
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient, Response

import app as app_module
from server import lifecycle, readiness_reads
from server.lifecycle import OperatorIngressDrift
from server.readiness_reads import BoundedRead
from server.reconcile import (
    PRESENCE_MISSING,
    PRESENCE_NEVER_CHECKED,
    PRESENCE_PRESENT,
    InstallationPresence,
    ReconciliationReport,
)

LOGGER_NAME = "server.readiness_reads"

#: The bound the endpoint tests run under, monkeypatched over the real ten seconds.
WAIT = 0.05

#: How long a test gives any one wait before calling the bound missing. Never reached when the
#: bound holds; without it, a regression would hang the suite instead of failing it.
GUARD_SECONDS = 2.0

SEALED_CIDR = "203.0.113.7/32"
STALE = OperatorIngressDrift(sealed_cidr=SEALED_CIDR, observed_cidr="198.51.100.4/32")


class Clock:
    """Monotonic seconds the test moves by hand, so a logged duration is exact."""

    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def _running_task() -> asyncio.Task[Any]:
    task = asyncio.current_task()
    assert task is not None
    return task


class GatedRead:
    """A coroutine read that answers only once the test opens its gate, recording every call.

    A failing one raises a fresh `raises` and keeps no frame local naming its task: holding the
    raised instance, or such a local, keeps the failed task reachable from the test, so it is never
    collected and an unretrieved exception could not be seen.
    """

    def __init__(
        self, value: object = "fresh", *, raises: type[BaseException] | None = None
    ) -> None:
        self.value = value
        self.raises = raises
        self.gate = asyncio.Event()
        self.calls = 0
        self.cancelled = False
        #: The task each call ran as, which is the read's flight.
        self.tasks: list[asyncio.Task[Any]] = []

    async def __call__(self) -> object:
        self.calls += 1
        self.tasks.append(_running_task())
        try:
            await self.gate.wait()
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        if self.raises is not None:
            raise self.raises("the read failed after the request had stopped waiting")
        return self.value


async def guarded[T](awaitable: Awaitable[T]) -> T:
    """`awaitable`, or a failure after `GUARD_SECONDS`."""

    return await asyncio.wait_for(awaitable, timeout=GUARD_SECONDS)


async def finished(read: GatedRead) -> None:
    """Wait out every read the test has started, and `BoundedRead`'s bookkeeping after each.

    That bookkeeping is a done callback added before this one, so it has run when this returns.
    """

    await guarded(asyncio.wait(read.tasks))


def warnings_logged(caplog: pytest.LogCaptureFixture) -> list[tuple[int, str]]:
    return [(rec.levelno, rec.getMessage()) for rec in caplog.records if rec.name == LOGGER_NAME]


def slow_line(name: str, wait: float) -> tuple[int, str]:
    return (
        logging.WARNING,
        f"READINESS the {name} had not answered after {wait:g} s; /readyz answered with what it "
        "last knew",
    )


# --------------------------------------------------------------------------
# The helper
# --------------------------------------------------------------------------


def test_the_wait_outlasts_the_ingress_probes_worst_case() -> None:
    """Every echo at its socket timeout still answers inside the wait, so a probe that is only
    failing over is never answered from its cache instead."""

    assert readiness_reads.READINESS_READ_WAIT_SECONDS == 10.0
    assert readiness_reads.READINESS_READ_WAIT_SECONDS > (
        len(lifecycle.OPERATOR_IP_ENDPOINTS) * lifecycle.OPERATOR_INGRESS_PROBE_TIMEOUT_SECONDS
    )


async def test_a_read_that_answers_in_time_is_returned_as_it_is(caplog) -> None:
    async def read() -> str:
        return "fresh"

    bounded = BoundedRead(
        "installation sweep", read, lambda: pytest.fail("a read that answered needs no fallback")
    )

    assert await guarded(bounded.answer(within=1.0)) == "fresh"
    assert warnings_logged(caplog) == []


async def test_once_a_read_has_finished_the_next_request_reads_afresh() -> None:
    """Healthy reads behave as they did unbounded: one read per request, never a held result."""

    answers = iter(["first", "second"])
    calls: list[int] = []

    async def read() -> str:
        calls.append(1)
        return next(answers)

    bounded = BoundedRead("Round 5 cleanup read", read, lambda: None)

    assert await guarded(bounded.answer(within=1.0)) == "first"
    assert await guarded(bounded.answer(within=1.0)) == "second"
    assert len(calls) == 2


async def test_a_slow_read_answers_with_the_fallback_and_is_left_running() -> None:
    read = GatedRead("fresh")
    bounded = BoundedRead("installation sweep", read, lambda: "last known")

    assert await guarded(bounded.answer(within=0.01)) == "last known"
    flight = read.tasks[0]
    assert not flight.done()

    read.gate.set()
    await finished(read)

    # Never cancelled: it ran to its own answer after the request had stopped waiting.
    assert read.cancelled is False
    assert flight.result() == "fresh"
    # And the request after it reads afresh rather than being handed that finished result.
    assert await guarded(bounded.answer(within=1.0)) == "fresh"
    assert read.calls == 2


async def test_requests_during_one_slow_read_share_it() -> None:
    """The property that keeps a hung read from eating the executor: one read, however polled."""

    read = GatedRead()
    bounded = BoundedRead("installation sweep", read, lambda: "last known")

    answers = list(await guarded(asyncio.gather(*(bounded.answer(within=0.01) for _ in range(5)))))
    # And a monitor's next polls, each arriving after the last gave up: still the one read.
    for _ in range(3):
        answers.append(await guarded(bounded.answer(within=0.01)))

    assert answers == ["last known"] * 8
    assert read.calls == 1
    read.gate.set()
    await finished(read)


async def test_a_request_that_joins_a_read_waits_its_own_wait_on_it() -> None:
    read = GatedRead("fresh")
    bounded = BoundedRead("installation sweep", read, lambda: "last known")
    assert await guarded(bounded.answer(within=0.01)) == "last known"

    joined = asyncio.create_task(bounded.answer(within=GUARD_SECONDS / 2))
    await asyncio.sleep(0)  # it has joined the read in flight and is waiting on it
    read.gate.set()

    # The first request's deadline had passed; this one's had not, so it gets the answer.
    assert await guarded(joined) == "fresh"
    assert read.calls == 1


async def test_a_slow_read_is_named_once_and_its_late_answer_once_with_its_time(caplog) -> None:
    clock = Clock(1000.0)
    read = GatedRead("fresh")
    bounded = BoundedRead("installation sweep", read, lambda: "last known", clock=clock)

    for _ in range(3):
        assert await guarded(bounded.answer(within=0.01)) == "last known"
    clock.now = 1187.3
    read.gate.set()
    await finished(read)

    assert warnings_logged(caplog) == [
        slow_line("installation sweep", 0.01),
        (logging.WARNING, "READINESS the installation sweep answered after 187.3 s"),
    ]


async def test_a_late_exception_is_retrieved_and_named_with_its_time(caplog) -> None:
    """Consumed, so asyncio never prints "Task exception was never retrieved" for it."""

    loop = asyncio.get_running_loop()
    # The message alone: keeping the context would keep the task it names alive.
    reported: list[object] = []
    loop.set_exception_handler(lambda _loop, context: reported.append(context.get("message")))
    try:
        clock = Clock(1000.0)
        read = GatedRead(raises=ConnectionResetError)
        bounded = BoundedRead("Round 5 cleanup read", read, lambda: None, clock=clock)

        assert await guarded(bounded.answer(within=0.01)) is None
        clock.now = 1061.0
        read.gate.set()
        await finished(read)

        # Drop every reference to the failed read. asyncio reports an exception nobody retrieved
        # when its task is collected, and the weak reference shows that happened here.
        collected = weakref.ref(read.tasks[0])
        read.tasks.clear()
        del bounded
        gc.collect()
    finally:
        loop.set_exception_handler(None)

    assert reported == []
    assert collected() is None
    assert warnings_logged(caplog) == [
        slow_line("Round 5 cleanup read", 0.01),
        (
            logging.WARNING,
            "READINESS the Round 5 cleanup read answered after 61.0 s by raising "
            "ConnectionResetError",
        ),
    ]


async def test_an_exception_inside_the_wait_reaches_the_caller_as_it_always_did(caplog) -> None:
    async def read() -> str:
        raise RuntimeError("the read broke its contract")

    bounded = BoundedRead(
        "operator ingress probe", read, lambda: pytest.fail("an answer in time is not a timeout")
    )

    with pytest.raises(RuntimeError, match="broke its contract"):
        await guarded(bounded.answer(within=1.0))
    assert warnings_logged(caplog) == []


def test_a_read_in_flight_on_another_event_loop_is_never_joined(caplog) -> None:
    """A task belongs to its loop, and the suite builds many; joining another's would hang."""

    clock = Clock(1000.0)
    loops: list[asyncio.AbstractEventLoop] = []

    async def read() -> str:
        loops.append(asyncio.get_running_loop())
        if len(loops) == 1:
            await asyncio.Event().wait()  # the first loop's read never answers
        return "fresh"

    bounded = BoundedRead("installation sweep", read, lambda: "last known", clock=clock)
    with asyncio.Runner() as first:
        assert first.run(guarded(bounded.answer(within=0.01))) == "last known"
        with asyncio.Runner() as second:
            # The first loop's read is still in flight, on a loop that is not running.
            assert second.run(guarded(bounded.answer(within=GUARD_SECONDS / 2))) == "fresh"
        # Closing the first loop is the one thing that cancels a read, and that is said too.
        clock.now = 1003.5

    assert len(loops) == 2 and loops[0] is not loops[1]
    assert warnings_logged(caplog) == [
        slow_line("installation sweep", 0.01),
        (
            logging.WARNING,
            "READINESS the installation sweep was cancelled after 3.5 s without answering",
        ),
    ]


# --------------------------------------------------------------------------
# Through the app
# --------------------------------------------------------------------------


@pytest.fixture
async def gates():
    """Gates for hung reads, every one opened before this test's event loop closes.

    Async on purpose. Closing a loop waits for its executor's threads, the hung ones included, and
    pytest-asyncio closes the loop before it runs a sync fixture's teardown but after an async
    fixture's. Opening the gates here is what lets the loop close.
    """

    made: list[threading.Event] = []

    def gate() -> threading.Event:
        event = threading.Event()
        made.append(event)
        return event

    yield gate
    for event in made:
        event.set()


def _healthy_box(monkeypatch) -> None:
    """A durable, verified, settled process, with every read bounded at `WAIT`.

    The state a demo runs in, and so the one in which "does this degrade?" has a visible answer.
    """

    state = app_module.app.state
    ready_gate = SimpleNamespace(
        status=SimpleNamespace(ring_ready=True, maintenance_state="ready", maintenance_detail=None),
        recovery=None,
        round5_recovery=None,
    )
    for name, value in (
        ("coordination_mode", "lakebase"),
        ("readiness_verified", True),
        ("credential_sentry", None),
        ("restart_history", None),
        ("startup_reap", None),
        ("readiness_gate", ready_gate),
    ):
        monkeypatch.setattr(state, name, value, raising=False)
    monkeypatch.setattr(readiness_reads, "READINESS_READ_WAIT_SECONDS", WAIT)


def _hang_the_sweep(
    monkeypatch, gate: threading.Event, *, last: InstallationPresence | None
) -> list[int]:
    """The real sweep, its cache expired on `last`, held inside the account read until `gate`
    opens. Returns the thread each sweep ran on, one entry per sweep started."""

    sweeps: list[int] = []
    monkeypatch.setattr(lifecycle, "_INSTALLATION_PRESENCE", (0.0, last, None))
    monkeypatch.setattr(lifecycle, "load_manifest", lambda: SimpleNamespace(run_id="ad-test-001"))

    def account_read(*_args, **_kwargs) -> ReconciliationReport:
        sweeps.append(threading.get_ident())
        gate.wait(timeout=5.0)
        return ReconciliationReport(run_id="ad-test-001")

    monkeypatch.setattr(lifecycle, "reconcile_live", account_read)
    return sweeps


def _hang_the_probe(
    monkeypatch, gate: threading.Event, *, last: OperatorIngressDrift | None
) -> list[float]:
    """The real ingress probe, its cache expired on `last`, held inside the echo until `gate`
    opens. The echo then names the sealed address, so the probe's own verdict is no drift."""

    probes: list[float] = []
    monkeypatch.setattr(lifecycle, "_OPERATOR_INGRESS_VERDICT", (0.0, last))
    monkeypatch.setattr(
        lifecycle,
        "load_manifest",
        lambda: SimpleNamespace(aws=SimpleNamespace(operator_cidr=SEALED_CIDR)),
    )

    def echo(*, timeout_seconds: float) -> str:
        probes.append(timeout_seconds)
        gate.wait(timeout=5.0)
        return SEALED_CIDR

    monkeypatch.setattr(lifecycle, "detect_operator_cidr", echo)
    return probes


def _record_flights(monkeypatch, name: str) -> list[asyncio.Task[Any]]:
    """Each read `/readyz` starts through `app.<name>`, recorded as it starts and then run for real.

    The task recorded is the read's flight, which the test waits out once it opens the gate.
    """

    real = getattr(app_module, name)
    flights: list[asyncio.Task[Any]] = []

    async def recorded(**kwargs: Any) -> Any:
        task = asyncio.current_task()
        assert task is not None
        flights.append(task)
        return await real(**kwargs)

    monkeypatch.setattr(app_module, name, recorded)
    return flights


def _client() -> AsyncClient:
    return AsyncClient(
        transport=ASGITransport(app=app_module.app), base_url="http://anti-demo.test"
    )


async def _readyz(client: AsyncClient) -> Response:
    return await guarded(client.get("/readyz"))


async def test_a_hung_sweep_answers_in_time_with_the_last_verdict(monkeypatch, gates) -> None:
    """A known loss stays reported while the sweep that would update it is stuck."""

    _healthy_box(monkeypatch)
    gate = gates()
    last = InstallationPresence(PRESENCE_MISSING, sealed=3, absent=1, cloud="gcp")
    sweeps = _hang_the_sweep(monkeypatch, gate, last=last)
    flights = _record_flights(monkeypatch, "installation_presence_async")

    async with _client() as client:
        response = await _readyz(client)
    gate.set()
    await guarded(asyncio.wait(flights))

    payload = response.json()
    assert response.status_code == 200
    assert payload["installation_state"] == PRESENCE_MISSING
    assert payload["installation_detail"] == last.detail
    assert (payload["installation_sealed_resources"], payload["installation_absent_resources"]) == (
        3,
        1,
    )
    assert payload["status"] == "degraded"
    assert payload["degraded_detail"] == last.detail
    assert len(sweeps) == 1
    # The sweep it stopped waiting for finished into its own cache, for the next poll.
    landed = lifecycle.last_installation_presence()
    assert landed is not None and landed.state == PRESENCE_PRESENT


@pytest.mark.parametrize(
    "cloud, words",
    [
        (
            None,
            "THE SEALED AWS INFRASTRUCTURE HAS NOT BEEN CHECKED yet in this process, so its 0 "
            "sealed resources are neither confirmed present nor confirmed gone.",
        ),
        (
            "aws",
            "THE SEALED AWS INFRASTRUCTURE HAS NOT BEEN CHECKED yet in this process, so its 0 "
            "sealed resources are neither confirmed present nor confirmed gone.",
        ),
        (
            "azure",
            "THE SEALED AZURE INFRASTRUCTURE HAS NOT BEEN CHECKED yet in this process, so its 0 "
            "sealed resources are neither confirmed present nor confirmed gone.",
        ),
        (
            "gcp",
            "THE SEALED GCP INFRASTRUCTURE HAS NOT BEEN CHECKED yet in this process, so its 0 "
            "sealed resources are neither confirmed present nor confirmed gone.",
        ),
    ],
    ids=["no run manager", "aws", "azure", "gcp"],
)
async def test_a_hung_first_sweep_reports_never_checked_in_its_own_clouds_words(
    monkeypatch, gates, cloud, words
) -> None:
    """Nobody has looked yet, which is the first seconds of every process and not a fault.

    Said in the installation's own cloud: an Azure or Google Cloud installation must not be told
    its AWS infrastructure has not been checked.
    """

    _healthy_box(monkeypatch)
    if cloud is not None:
        monkeypatch.setattr(
            app_module.app.state, "run_manager", SimpleNamespace(cloud=cloud), raising=False
        )
    gate = gates()
    sweeps = _hang_the_sweep(monkeypatch, gate, last=None)
    flights = _record_flights(monkeypatch, "installation_presence_async")

    async with _client() as client:
        response = await _readyz(client)
    gate.set()
    await guarded(asyncio.wait(flights))

    payload = response.json()
    assert response.status_code == 200
    assert payload["installation_state"] == PRESENCE_NEVER_CHECKED
    assert payload["installation_detail"] == words
    assert payload["installation_checked"] is False
    assert payload["status"] == "ready"
    assert payload["degraded"] is False
    assert payload["degraded_detail"] is None
    assert len(sweeps) == 1


@pytest.mark.parametrize(
    "last, status, detail",
    [(STALE, "degraded", STALE.detail), (None, "ready", None)],
    ids=["last verdict drifted", "no verdict yet"],
)
async def test_a_hung_ingress_probe_answers_in_time_with_the_last_verdict(
    monkeypatch, gates, last, status, detail
) -> None:
    _healthy_box(monkeypatch)
    gate = gates()
    probes = _hang_the_probe(monkeypatch, gate, last=last)
    flights = _record_flights(monkeypatch, "operator_ingress_drift_async")

    async with _client() as client:
        response = await _readyz(client)
    gate.set()
    await guarded(asyncio.wait(flights))

    payload = response.json()
    assert response.status_code == 200
    assert payload["status"] == status
    assert payload["degraded_detail"] == detail
    assert payload["degraded_capabilities"] == list(last.capabilities if last else ())
    assert probes == [lifecycle.OPERATOR_INGRESS_PROBE_TIMEOUT_SECONDS]
    # The probe it stopped waiting for still landed: the address matches now, so no drift.
    assert lifecycle.last_operator_ingress_drift() is None


async def test_polls_during_one_hung_sweep_start_one_sweep(monkeypatch, gates, caplog) -> None:
    """Two at once and a monitor's next poll: one sweep, one thread, one warning of each kind."""

    _healthy_box(monkeypatch)
    gate = gates()
    last = InstallationPresence(PRESENCE_PRESENT, sealed=19, cloud="gcp")
    sweeps = _hang_the_sweep(monkeypatch, gate, last=last)
    flights = _record_flights(monkeypatch, "installation_presence_async")

    async with _client() as client:
        together = await asyncio.gather(_readyz(client), _readyz(client))
        after = await _readyz(client)
    gate.set()
    await guarded(asyncio.wait(flights))

    assert len(sweeps) == 1
    assert len(flights) == 1
    for response in (*together, after):
        assert response.status_code == 200
        assert response.json()["installation_state"] == PRESENCE_PRESENT
        assert response.json()["installation_sealed_resources"] == 19
    logged = warnings_logged(caplog)
    assert logged[0] == slow_line("installation sweep", WAIT)
    assert len(logged) == 2
    assert logged[1][0] == logging.WARNING
    assert logged[1][1].startswith("READINESS the installation sweep answered after ")


async def test_a_cleanup_read_that_never_answers_leaves_no_overlay(monkeypatch) -> None:
    """Unknown, not blocked: Round 5's READY is not withdrawn over a read that is only slow."""

    _healthy_box(monkeypatch)
    answer = asyncio.Event()
    flights: list[asyncio.Task[Any]] = []

    async def round5_durable_cleanup_overlay() -> dict[str, object]:
        task = asyncio.current_task()
        assert task is not None
        flights.append(task)
        await answer.wait()
        return {
            "round5_cleanup_detail": "ROUND 5 NOT STARTABLE · DURABLE CLEANUP IS STILL ACTIVE",
            "round5_cleanup_scope": "prebell_resident",
        }

    monkeypatch.setattr(
        app_module.app.state,
        "run_manager",
        SimpleNamespace(round5_durable_cleanup_overlay=round5_durable_cleanup_overlay),
        raising=False,
    )

    async with _client() as client:
        stuck = await _readyz(client)
        answer.set()
        await guarded(asyncio.wait(flights))
        # Its answer reached nobody; the next poll reads afresh, and that read answers in time.
        fresh = await _readyz(client)

    assert stuck.status_code == 200
    payload = stuck.json()
    assert payload["status"] == "ready"
    assert "round5_cleanup_scope" not in payload
    assert payload.get("round5_ring_ready") is not False
    assert payload["round5_cleanup_owed_detail"] != (
        "ROUND 5 NOT STARTABLE · DURABLE CLEANUP IS STILL ACTIVE"
    )
    assert len(flights) == 2
    overlaid = fresh.json()
    assert overlaid["round5_ring_ready"] is False
    assert overlaid["round5_cleanup_owed"] is True
    assert overlaid["round5_cleanup_scope"] == "prebell_resident"
    assert overlaid["round5_cleanup_owed_detail"] == (
        "ROUND 5 NOT STARTABLE · DURABLE CLEANUP IS STILL ACTIVE"
    )


async def test_a_cleanup_read_that_raises_in_time_still_fails_closed(monkeypatch) -> None:
    """The handler's final guard stands: a raise inside the wait withdraws Round 5's READY."""

    _healthy_box(monkeypatch)

    async def round5_durable_cleanup_overlay() -> dict[str, object]:
        raise RuntimeError("a replacement manager that raises")

    monkeypatch.setattr(
        app_module.app.state,
        "run_manager",
        SimpleNamespace(round5_durable_cleanup_overlay=round5_durable_cleanup_overlay),
        raising=False,
    )

    async with _client() as client:
        payload = (await _readyz(client)).json()

    assert payload["round5_ring_ready"] is False
    assert payload["round5_cleanup_owed"] is True
    assert payload["round5_cleanup_owed_detail"] == (
        "ROUND 5 NOT STARTABLE · DURABLE CLEANUP COULD NOT BE VERIFIED"
    )
