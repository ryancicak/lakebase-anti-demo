"""The Lakebase lane's wake at the bell, on a real PostgreSQL with psycopg's own connections.

`tests/test_round5_lane_database_wake.py` drives the step against a fake database. This drives it
through `DirectObserver`'s real login (`external_io.connect_runner_database`, psycopg 3) to a local
server, so what psycopg does with the step's connection is what is tested: the connection is
closed before any client would go, and a query that does not answer within its bound is given up
on its own connection, closed first, and asked again on a new one. The local server has no TLS, so
here alone the login is made without it; nothing else of the observer's path is changed.
"""

from __future__ import annotations

import asyncio
import shutil
import socket
import subprocess
import tempfile
import time
from pathlib import Path

import psycopg
import pytest

from runner import connection_spike_runner as runner

fanin = runner.fanin

pytestmark = pytest.mark.skipif(
    shutil.which("initdb") is None or shutil.which("pg_ctl") is None,
    reason="requires a local PostgreSQL (initdb/pg_ctl on PATH)",
)

PASSWORD = "fixture-only"


def _free_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = int(sock.getsockname()[1])
    sock.close()
    return port


@pytest.fixture(scope="module")
def server():
    tmp = Path(tempfile.mkdtemp(prefix="r5wake-"))
    data = tmp / "data"
    subprocess.run(
        ["initdb", "-D", str(data), "-U", "postgres", "--auth=trust", "--no-sync"],
        check=True,
        capture_output=True,
    )
    port = _free_port()
    subprocess.run(
        [
            "pg_ctl",
            "-D",
            str(data),
            "-l",
            str(tmp / "log"),
            "-o",
            f"-p {port} -c listen_addresses=127.0.0.1 -c unix_socket_directories={tmp}",
            "-w",
            "start",
        ],
        check=True,
        capture_output=True,
    )
    admin = {"host": "127.0.0.1", "port": port, "dbname": "postgres", "user": "postgres"}
    deadline = time.monotonic() + 20
    while True:
        try:
            with psycopg.connect(**admin, connect_timeout=3, autocommit=True) as connection:
                connection.execute(f"CREATE ROLE {fanin.OBSERVER_ROLE} LOGIN PASSWORD '{PASSWORD}'")
            break
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.2)
    try:
        yield admin
    finally:
        subprocess.run(["pg_ctl", "-D", str(data), "-m", "immediate", "stop"], capture_output=True)
        shutil.rmtree(tmp, ignore_errors=True)


@pytest.fixture
def without_tls(monkeypatch: pytest.MonkeyPatch) -> None:
    real = fanin.connect_runner_database

    async def connect(descriptor, **kwargs):
        kwargs.update(tls_mode="disable", trust_bundle_path=None)
        return await real(descriptor, **kwargs)

    monkeypatch.setattr(fanin, "connect_runner_database", connect)


def _target(server: dict) -> dict[str, object]:
    return {
        "lane_id": "lakebase",
        "observer_database": {
            "host": server["host"],
            "port": server["port"],
            "dbname": server["dbname"],
            "user": fanin.OBSERVER_ROLE,
            "password": PASSWORD,
            "credential_sha256": "b" * 64,
        },
    }


def _observer_sessions(server: dict) -> list[str]:
    """The observer role's sessions the server still lists, by their last statement, once the
    ones a closing client has ended are gone (a backend leaves a moment after its client's
    Terminate)."""

    deadline = time.monotonic() + 2.0
    while True:
        with psycopg.connect(**server, autocommit=True) as connection:
            rows = connection.execute(
                "SELECT query, state FROM pg_stat_activity WHERE usename = %s",
                (fanin.OBSERVER_ROLE,),
            ).fetchall()
        still_running = [str(query) for query, state in rows if state == "active"]
        if len(still_running) == len(rows) or time.monotonic() > deadline:
            return [str(query) for query, _state in rows]
        time.sleep(0.05)


async def _wake(server: dict) -> None:
    await runner._wake_lane_database(
        _target(server),
        run_id="job-lane-database-wake-pg",
        cancelled=asyncio.Event(),
        dwell_seconds=150.0,
        released_at=asyncio.get_running_loop().time(),
    )


async def test_a_real_server_answers_and_the_wake_leaves_no_session_behind(
    server: dict,
    without_tls: None,
    capsys: pytest.CaptureFixture[str],
) -> None:
    await _wake(server)

    assert await asyncio.to_thread(_observer_sessions, server) == []
    [line] = [
        line
        for line in capsys.readouterr().out.splitlines()
        if line.startswith(runner.LANE_DATABASE_WAKE_TRACE_PREFIX)
    ]
    assert '"outcome":"answered"' in line and '"connection_attempts":1' in line


async def test_a_query_that_hangs_on_a_real_server_is_given_up_at_its_bound_and_asked_again(
    server: dict,
    without_tls: None,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """psycopg meets a cancelled query by asking the server to cancel it and waiting for the
    reply; the step closes the connection first, so the cancellation returns whatever the server
    does, and the next connection is asked."""

    monkeypatch.setattr(runner, "LANE_DATABASE_WAKE_QUERY_SECONDS", 0.5)
    real_verify = fanin.DirectObserver._verify_identity
    calls = {"count": 0}

    async def hangs_once(self) -> None:
        calls["count"] += 1
        if calls["count"] == 1:
            async with self.connection.cursor() as cursor:
                await cursor.execute("SELECT pg_sleep(5)", prepare=False)
        await real_verify(self)

    monkeypatch.setattr(fanin.DirectObserver, "_verify_identity", hangs_once)
    began = time.monotonic()

    await _wake(server)

    assert time.monotonic() - began < 3.0
    assert calls["count"] == 2
    # The given-up query's backend runs out its sleep on the server, its client long gone; the
    # connection that answered left nothing behind.
    assert await asyncio.to_thread(_observer_sessions, server) == ["SELECT pg_sleep(5)"]
    [line] = [
        line
        for line in capsys.readouterr().out.splitlines()
        if line.startswith(runner.LANE_DATABASE_WAKE_TRACE_PREFIX)
    ]
    assert '"outcome":"answered"' in line and '"connection_attempts":2' in line
