"""How long `/readyz` waits on each of its reads, and what it says about one that has not answered.

`GET /readyz` (and its alias `/api/ready`) awaits three reads: the operator ingress probe and the
installation sweep, each a thread behind a cache that refreshes inside whichever request finds it
expired, and Round 5's durable cleanup read, a coroutine against the coordination database. Until
this module it awaited them with no upper bound, and every request that arrived during a slow
refresh started a refresh of its own.

FINDINGS 71, on the live GCP installation on 2026-11-11: from 9:51:45 to 9:54:48 AM US Central,
three consecutive `/readyz` requests went unanswered for 60 s each, while in the same minutes the
App answered 465 polls of `/api/bout/all` and `/api/sessions/<id>` with no gap over 4 s and a
Round 3 bout armed and ran normally. Before and after, `/readyz` answered in about 0.3 s. Which
read hung is not known: the App's log for those minutes rolled off. The two warnings
`BoundedRead` writes for a slow read -- its name when a request first gives up on it, and its
total time when it finally answers -- are what will name it the next time.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import time
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from typing import Any

LOGGER = logging.getLogger(__name__)

#: How long `/readyz` waits on each of its three reads, per request.
#:
#: Ten seconds because the ingress probe's legitimate worst case is three HTTPS echoes at
#: `OPERATOR_INGRESS_PROBE_TIMEOUT_SECONDS` (3 s) each: a probe that is only failing over from one
#: echo to the next still answers inside it. A read that answers inside the wait is returned and
#: cached exactly as it was before this bound existed, so on every edition nothing changes while
#: the reads are healthy; the bound decides only what a request says about a read that has not
#: answered. Measured on the live GCP App after FINDINGS 71: of 72 polls 10 s apart, the three that
#: refreshed a cache took 2.2 s, 13.7 s and 2.9 s. The 13.7 s one would now be answered at 10 s
#: with what the process last knew, and its result would still serve the next poll.
READINESS_READ_WAIT_SECONDS = 10.0


@dataclass(eq=False)
class _Flight[T]:
    """One read in flight: its task, when it started, and whether a request has given up on it."""

    task: asyncio.Task[T]
    started_at: float
    overdue: bool = False


class BoundedRead[T]:
    """One of `/readyz`'s reads, waited on for a bounded time, one at a time, never cancelled.

    `answer(within=...)` starts the read, or joins the one already in flight, and waits at most
    `within` seconds for it. A read that answers in time is returned as it is; one that has not is
    left running and the request gets `fallback()`, which says only what the process already knows:
    it may not block, and it may not guess. The read's own result still lands where it always did,
    in its own cache, so the next request has it.

    **Single flight is not optional.** A bound without it would leave one more blocked thread in
    asyncio's default executor for every poll of a hung read. That executor has min(32, CPUs + 4)
    workers, shared by every `asyncio.to_thread` in the App, so a monitor polling every few seconds
    would fill it within minutes and starve every `asyncio.to_thread` in the App. With it, a hung
    read holds one thread however often it is polled, and a request that arrives while the read is
    in flight waits on that same read, for up to its own wait.

    **Never cancelled, as one rule for all three.** Two of the reads are threads, which cannot be
    cancelled, and the coroutine is held to the same rule so that what a slow read does never
    depends on which kind it is. `asyncio.wait` returns at the deadline and cancels nothing, and a
    request that is itself cancelled while it waits leaves the read alone as well.

    **Shared only on the event loop that started it, and only while it runs.** A task belongs to
    its loop, and the test suite builds many (Starlette's TestClient runs the app on a loop of its
    own), so a read in flight on another loop is never joined: a new one starts. Once a read has
    finished, the next request starts a fresh one rather than being handed the finished result. The
    two cached reads answer a fresh call from the cache the late result landed in, for the cost of
    a thread hop, and the cleanup read is read live for every request, as it always has been; a
    result held here would make it quietly stale.

    **Two warnings per slow read, never one per request**, because they are how the next hang gets
    its cause named: one when a request first gives up on it, and one when it finally finishes,
    with its total time on the injected `clock` and, if it finished by raising, the exception's
    type. That exception is retrieved there, so asyncio never reports it as never retrieved.
    """

    def __init__(
        self,
        name: str,
        read: Callable[[], Coroutine[Any, Any, T]],
        fallback: Callable[[], T],
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.name = name
        self._read = read
        self._fallback = fallback
        self._clock = clock
        self._flight: _Flight[T] | None = None
        # The event loop holds tasks only weakly. Every read is held here until it finishes,
        # including one whose flight was replaced by a read started on another loop.
        self._running: set[asyncio.Task[T]] = set()

    async def answer(self, *, within: float) -> T:
        """The read's value if it answers within `within` seconds of this call, else `fallback()`.

        A read that raises inside the wait raises here, exactly as the unbounded await did.
        """

        flight = self._join_or_start()
        await asyncio.wait((flight.task,), timeout=within)
        if flight.task.done():
            return flight.task.result()
        if not flight.overdue:
            flight.overdue = True
            LOGGER.warning(
                "READINESS the %s had not answered after %s s; /readyz answered with what it "
                "last knew",
                self.name,
                f"{within:g}",
            )
        return self._fallback()

    def _join_or_start(self) -> _Flight[T]:
        loop = asyncio.get_running_loop()
        flight = self._flight
        if flight is not None and not flight.task.done() and flight.task.get_loop() is loop:
            return flight
        started_at = self._clock()
        task = loop.create_task(self._read(), name=f"readiness read: {self.name}")
        flight = _Flight(task, started_at)
        self._flight = flight
        self._running.add(task)
        task.add_done_callback(functools.partial(self._finished, flight))
        return flight

    def _finished(self, flight: _Flight[T], task: asyncio.Task[T]) -> None:
        """Retrieve how the read ended, and say so if a request gave up waiting for it."""

        self._running.discard(task)
        if self._flight is flight:
            self._flight = None
        # Retrieved whether or not anybody gave up on it: an exception never retrieved is printed
        # as "Task exception was never retrieved" when the task is collected.
        failure = None if task.cancelled() else task.exception()
        if not flight.overdue:
            return
        elapsed = self._clock() - flight.started_at
        if task.cancelled():
            # Nothing here cancels a read; an event loop that closes with one running does.
            LOGGER.warning(
                "READINESS the %s was cancelled after %.1f s without answering", self.name, elapsed
            )
        elif failure is not None:
            LOGGER.warning(
                "READINESS the %s answered after %.1f s by raising %s",
                self.name,
                elapsed,
                type(failure).__name__,
            )
        else:
            LOGGER.warning("READINESS the %s answered after %.1f s", self.name, elapsed)
