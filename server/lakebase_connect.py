"""A Lakebase connect that is made again while the compute is still starting.

A Lakebase compute suspends 60 s after its last query (`capacity.LAKEBASE_SUSPEND_SECONDS`) and
starts again at the next login. Rounds 2, 3, 4 and 6 log in to computes that may have suspended,
and each did so in one attempt: on 2026-12-09 a Round 3 arm's one connect failed, and the arm
was refused. The competitors' connects are made again
while their database is not ready (`safe_change_live._AwsSafeChangeAdapter._connect_target`);
this is the same rule for Lakebase's.

A connect that times out, or that the server refuses as not ready (no SQLSTATE, class 08, or
57P03), is made again on a new connection `LAKEBASE_CONNECT_PAUSE_SECONDS` later, until
`LAKEBASE_CONNECT_PATIENCE_SECONDS` after the first attempt. Each attempt keeps its own connect
timeout, and the bound is checked after each failed attempt, so a connect ends within the patience
and one more attempt. A failure that carries any other SQLSTATE (a refused credential, a
permission), and any other exception, is raised at once (see `server_not_ready` for what psycopg
reports). A cancellation passes straight through: the pause is an awaited sleep, so a towel
or a lane's bound that lands there ends the connect at once. The lookups a connect needs (the
endpoint's host, the OAuth credential, the database user) are the caller's, made once, outside
the attempts: a Lakebase OAuth credential lasts an hour.

A connect whose first attempt found the server not ready leaves one WARNING,
`lakebase_connect_waited`, for the release bar to count: the round, the attempts, the seconds,
what failed last as a SQLSTATE or an exception class, and whether it connected or gave up. Never
a message: psycopg's names the host, the address and the login role.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable

import psycopg

LOGGER = logging.getLogger(__name__)

#: How long a Lakebase connect keeps trying, from its first attempt: the readiness bound the AWS
#: competitors' connects have (`ANTI_DEMO_SAFE_CHANGE_CONNECTION_READY_TIMEOUT_SECONDS`).
LAKEBASE_CONNECT_PATIENCE_SECONDS = 120.0
#: The pause before each new attempt. Short, because on a lane's clock it counts against Lakebase.
LAKEBASE_CONNECT_PAUSE_SECONDS = 0.5


def server_not_ready(sqlstate: str | None) -> bool:
    """Whether a failed connect's SQLSTATE says the server is not ready yet, rather than no.

    None is a connect without the server's answer: a timeout, a reset, a name that does not
    resolve yet. psycopg 3.3 reports every login the server refuses that way too (it keeps only
    libpq's message), so those are made again until the patience runs out, as the competitors'
    are. Class 08 is a connection exception, and 57P03 is "cannot connect now", a server still
    starting. The rule `_connect_target` applies to the competitors' connects.
    """

    return sqlstate is None or sqlstate.startswith("08") or sqlstate == "57P03"


def failure_token(error: BaseException) -> str:
    """What failed, as its SQLSTATE or else its exception class: never its words.

    A wrapper with no SQLSTATE of its own names the psycopg error it wraps, so a connect that
    timed out reads ``ConnectionTimeout`` through Round 2's refusal wrapper as it does bare.
    """

    sqlstate = getattr(error, "sqlstate", None)
    if isinstance(sqlstate, str) and len(sqlstate) == 5 and sqlstate.isalnum():
        return sqlstate
    cause = error.__cause__
    if isinstance(cause, psycopg.Error):
        return type(cause).__name__
    return type(error).__name__


async def connect_through_wake[T](
    connect: Callable[[], Awaitable[T]],
    *,
    round_number: int,
    clock: Callable[[], float],
    sleep: Callable[[float], Awaitable[object]],
    refusals: tuple[type[BaseException], ...] = (psycopg.OperationalError,),
    patience_seconds: float = LAKEBASE_CONNECT_PATIENCE_SECONDS,
    unreachable: Callable[[], BaseException] | None = None,
) -> T:
    """``connect()``, made again on a new connection while the compute is still starting.

    ``connect`` makes one new connection and nothing else. ``refusals`` are the exception types
    that carry the server's answer as ``.sqlstate``: psycopg's ``OperationalError``, or a lane's
    own wrapper of one. One whose answer is `server_not_ready` is made again, as is a bare
    ``OSError`` or ``TimeoutError``; any other exception is raised at once. Past the patience the
    last failure is raised, or the exception ``unreachable`` builds, chained from it.
    """

    started = clock()
    attempts = 0
    # The last failure made again. Once there is one, the connect has waited, and says so once.
    last: BaseException | None = None

    def waited(error: BaseException, outcome: str) -> None:
        LOGGER.warning(
            "lakebase_connect_waited round=%d attempts=%d seconds=%.1f last=%s outcome=%s",
            round_number,
            attempts,
            clock() - started,
            failure_token(error),
            outcome,
        )

    while True:
        attempts += 1
        try:
            connection = await connect()
        except refusals as error:
            if not server_not_ready(getattr(error, "sqlstate", None)):
                if last is not None:
                    waited(error, "gave_up")
                raise
            last = error
        except (OSError, TimeoutError) as error:
            last = error
        except BaseException as error:
            # A cancellation, or a failure that is not the server's answer, as it came.
            if last is not None:
                waited(error, "gave_up")
            raise
        else:
            if last is not None:
                waited(last, "connected")
            return connection
        if clock() - started >= patience_seconds:
            waited(last, "gave_up")
            if unreachable is None:
                raise last
            raise unreachable() from last
        try:
            await sleep(LAKEBASE_CONNECT_PAUSE_SECONDS)
        except BaseException as error:
            waited(error, "gave_up")
            raise


__all__ = [
    "LAKEBASE_CONNECT_PATIENCE_SECONDS",
    "LAKEBASE_CONNECT_PAUSE_SECONDS",
    "connect_through_wake",
    "failure_token",
    "server_not_ready",
]
