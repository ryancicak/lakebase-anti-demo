"""runner/gcp_runner.py: the AWS Round 5 harness, unchanged, on Pub/Sub and Secret Manager.

The harness reaches AWS through two boto3 clients alone. The Google entry point stands in for both,
so the harness files stay exactly as AWS seals them (Ryan, 2026-10-20). These pin that the stand-ins
answer in the shapes the harness reads, that the competitor's master secret reaches the harness as
the JSON it reads, that only the competitor's bout clients get the pooled port and sslmode=require,
that under it the harness's own client answers the server's login challenge with its record left
unverified (bout 7, 2026-11-11: no client of the competitor's address could log in), that nothing
else of boto3 can be reached, that the watcher answers each request once, and that every
guest-attribute key it writes is one segment (run 9, 2026-11-10: a key with a slash is refused
with 400 and crash-looped the watcher). And that each thread's control-plane connection is kept
between the harness's calls, proved before it is lent again and replaced when dead, aged, rotated
or opened by another process (FINDINGS 65, 2026-11-11: a new connection to a Lakebase endpoint on
Google Cloud stalls now and then for seconds, and the harness opened one per heartbeat). And that
a login the server answers with an internal error (XX000) is retried in its slot like a refused
one, inside the harness's own budgets, by the parent and by every spawned worker, and journaled in
the server's words (FINDINGS 79, 2026-11-11: one such login failed a bout on an endpoint fixed at
2 CU; Ryan: "Retry it, both lanes"). And that a login that times out is retried the same way, on a
new connection, and journaled (FINDINGS 96, 2026-11-13: one login of a bout's 10,000 was still
unfinished at the harness's 20 s and failed the bout; Ryan: "Retry it, both lanes"), with the
harness's own files left as main has them, byte for byte.
"""

from __future__ import annotations

import asyncio
import base64
import errno
import hashlib
import inspect
import json
import math
import os
import random
import re
import socket
import ssl
import struct
import subprocess
import sys
import textwrap
import threading
import time
import urllib.error
from collections.abc import Callable, Iterable
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from psycopg import pq

RUNNER = Path(__file__).resolve().parent.parent / "runner"
sys.path.insert(0, str(RUNNER))

import gcp_io  # noqa: E402
import gcp_runner  # noqa: E402
import round5_fanin  # noqa: E402

PROJECT = "example-project"
QUEUE = f"pubsub://{PROJECT}/lad-test-r5-runner-1-pull"
MASTER = "lad-test-alloydb-password"
MASTER_ARN = f"arn:aws:secretsmanager:us-west1:000000000000:secret:{MASTER}"
CONTROL_ARN = "arn:aws:secretsmanager:us-west1:000000000000:secret:lad-test-r5-runner-1-control"
#: Where the watcher keeps its last request on a VM: beside the runner's files, the install root.
INSTALLED_LAST_REQUEST_PATH = gcp_runner.LAST_REQUEST_PATH


@pytest.fixture(autouse=True)
def watcher_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The watcher's last-request file, in each test's own directory: never the repository's."""

    path = tmp_path / "last-request-id"
    monkeypatch.setattr(gcp_runner, "LAST_REQUEST_PATH", path)
    return path


def test_the_master_secret_reaches_the_harness_as_json_and_a_dsn_as_written() -> None:
    reads: dict[str, str | None] = {MASTER: "pw-only", "lad-test-r5-runner-1-control":
                                    "postgresql://control"}

    def read(project: str, name: str, credential: Any) -> str | None:
        assert project == PROJECT
        return reads.get(name)

    secrets = gcp_runner.SecretManagerSecrets(PROJECT, object(), read=read, master_secret=MASTER,
                                              master_login="postgres")
    master = json.loads(secrets.get_secret_value(SecretId=MASTER_ARN)["SecretString"])
    assert master == {"password": "pw-only", "username": "postgres"}
    assert secrets.get_secret_value(SecretId=CONTROL_ARN)["SecretString"] == (
        "postgresql://control")
    reads[MASTER] = json.dumps({"username": "admin", "password": "x"})
    assert json.loads(secrets.get_secret_value(SecretId=MASTER_ARN)["SecretString"]) == {
        "username": "admin", "password": "x"}
    with pytest.raises(ValueError):
        secrets.get_secret_value(SecretId="arn:aws:secretsmanager:x:1:secret:y")


def test_an_unwritten_or_not_yet_readable_secret_is_waited_out(capsys: Any) -> None:
    def unwritten(project: str, name: str, credential: Any) -> str | None:
        return None

    secrets = gcp_runner.SecretManagerSecrets(PROJECT, object(), read=unwritten)
    with pytest.raises(secrets.exceptions.ResourceNotFoundException):
        secrets.get_secret_value(SecretId=CONTROL_ARN)

    def refused(project: str, name: str, credential: Any) -> str | None:
        raise urllib.error.HTTPError("u", 403, "forbidden", {}, None)  # type: ignore[arg-type]

    waiting = gcp_runner.SecretManagerSecrets(PROJECT, object(), read=refused)
    for _ in range(2):
        with pytest.raises(gcp_runner.ResourceNotFoundException):
            waiting.get_secret_value(SecretId=CONTROL_ARN)
    assert capsys.readouterr().err.count("SECRET_MANAGER_REFUSED_WAITING") == 1


class Message:
    def __init__(self, body: str) -> None:
        self.body = body
        self.acknowledged = False
        self.left: list[float] = []

    def acknowledge(self) -> None:
        self.acknowledged = True

    def leave(self, visibility_timeout: float) -> None:
        self.left.append(visibility_timeout)


class Queue:
    def __init__(self, messages: list[Message]) -> None:
        self.pending = list(messages)

    def receive(self, wait_seconds: float) -> list[Message]:
        return [self.pending.pop(0)] if self.pending else []


def test_receive_and_delete_message_settle_the_pubsub_message_they_name() -> None:
    made: list[Message] = [Message("e1"), Message("e2")]
    sqs = gcp_runner.PubSubSqs(object(), queue_factory=lambda p, s, c: Queue(made))
    first = sqs.receive_message(QueueUrl=QUEUE)["Messages"][0]
    assert first["Body"] == "e1"
    sqs.delete_message(QueueUrl=QUEUE, ReceiptHandle=first["ReceiptHandle"])
    assert made[0].acknowledged
    second = sqs.receive_message(QueueUrl=QUEUE, VisibilityTimeout=30)["Messages"][0]
    # Still held at the next receive: handed back as left, with its visibility timeout.
    assert sqs.receive_message(QueueUrl=QUEUE) == {}
    assert made[1].left == [30.0] and not made[1].acknowledged
    with pytest.raises(ValueError, match="unknown receipt handle"):
        sqs.delete_message(QueueUrl=QUEUE, ReceiptHandle="nope")
    assert second["Body"] == "e2"
    with pytest.raises(ValueError, match="one control message"):
        sqs.receive_message(QueueUrl=QUEUE, MaxNumberOfMessages=5)


def test_nothing_else_of_boto3_exists_on_a_gcp_runner() -> None:
    clients = gcp_runner.GcpClients(PROJECT, SimpleNamespace(), master_secret=MASTER)
    assert isinstance(clients.client("sqs"), gcp_runner.PubSubSqs)
    assert isinstance(clients.client("secretsmanager", region_name="us-west1"),
                      gcp_runner.SecretManagerSecrets)
    with pytest.raises(RuntimeError, match="nothing here calls AWS"):
        clients.client("s3")


def test_only_the_competitors_bout_clients_get_the_pooled_port() -> None:
    def load(target: Any) -> dict[str, object]:
        return {"host": target.host, "port": 5432}

    harness = SimpleNamespace(_load_baseline_database=load, _database_config=None,
                              RunnerContractError=RuntimeError)
    gcp_runner.point_bouts_at_the_pooler(harness, 6432)
    competitor = SimpleNamespace(baseline_credential_id="rds", lane_id="competitor",
                                 host="10.20.0.5")
    lakebase = SimpleNamespace(baseline_credential_id="", lane_id="lakebase", host="lb")
    assert harness._load_baseline_database(competitor) == {"host": "10.20.0.5", "port": 6432}
    assert harness._load_baseline_database(lakebase) == {"host": "lb", "port": 5432}
    with pytest.raises(ValueError, match="port"):
        gcp_runner.point_bouts_at_the_pooler(harness, 70000)


def test_the_tls_shim_requires_tls_for_the_competitors_addresses_alone(capsys: Any) -> None:
    class Client:
        _start_tls = None
        _authentication_inner = None

    connects: list[tuple[dict[str, Any], dict[str, Any]]] = []

    async def connect(descriptor: dict[str, Any], **kwargs: Any) -> str:
        connects.append((descriptor, kwargs))
        return "connected"

    fanin = SimpleNamespace(PostgresClient=Client, connect_runner_database=connect)
    harness = SimpleNamespace(connect_runner_database=connect)
    context = gcp_runner.require_tls_for(harness, fanin, {"10.20.0.5"})
    assert context is not None and context.check_hostname is False

    asyncio.run(fanin.connect_runner_database({"host": "10.20.0.5"}, tls_mode="verify-full",
                                              trust_bundle_path="/b"))
    asyncio.run(fanin.connect_runner_database({"host": "lakebase.test"}, tls_mode="verify-full",
                                              trust_bundle_path="/b"))
    assert connects[0][1] == {"tls_mode": "require", "trust_bundle_path": None}
    assert connects[1][1] == {"tls_mode": "verify-full", "trust_bundle_path": "/b"}
    assert "TLS_REQUIRE_SHIM:10.20.0.5" in capsys.readouterr().err
    assert gcp_runner.require_tls_for(harness, fanin, ()) is None
    assert gcp_runner.require_tls_hosts("10.0.0.1, 10.0.0.2,") == {"10.0.0.1", "10.0.0.2"}


# A login under `require`, through the harness's own client (bout 7, 2026-11-11) ------------------

#: The competitor's private address (the unit's ANTI_DEMO_REQUIRE_TLS_HOSTS), Lakebase's pooled
#: host, and a host that is neither: documentation addresses and names.
COMPETITOR_HOST = "192.0.2.10"
LAKEBASE_HOST = "lakebase-pool.example.test"
OTHER_HOST = "203.0.113.30"
PASSWORD = "correct horse battery staple"


@pytest.fixture
def fanin(monkeypatch: pytest.MonkeyPatch) -> Any:
    """The sealed fan-in itself, as a VM imports it, with what the shims replace in it (the
    client's TLS upgrade, login and message handling, a lane's diagnostics, the retried codes)
    put back after each test: every test that imports the module shares it."""

    client = round5_fanin.PostgresClient
    for name in ("_start_tls", "_authentication_inner", "_handle_message", "connection_lost"):
        monkeypatch.setattr(client, name, vars(client)[name])
    lane = round5_fanin.LaneRuntime
    monkeypatch.setattr(lane, "record_connection_diagnostic",
                        vars(lane)["record_connection_diagnostic"])
    monkeypatch.setattr(round5_fanin, "connect_runner_database",
                        round5_fanin.connect_runner_database)
    monkeypatch.setattr(round5_fanin, "RETRYABLE_CONNECT_CODES",
                        round5_fanin.RETRYABLE_CONNECT_CODES)
    return round5_fanin


class SslObject:
    """What a negotiated channel says of itself (asyncio's ``ssl_object``)."""

    def version(self) -> str:
        return "TLSv1.3"

    def cipher(self) -> tuple[str, str, int]:
        return ("TLS_AES_256_GCM_SHA384", "TLSv1.3", 256)


class Wire:
    """A client's transport: what it wrote, and whether it paused reading or was aborted. A `tls`
    wire is what the loop's TLS upgrade hands back; a plain one carries no ``ssl_object``."""

    def __init__(self, *, tls: bool) -> None:
        self.tls = tls
        self.writes: list[bytes] = []
        self.paused = False
        self.aborted = False

    def write(self, data: bytes) -> None:
        self.writes.append(bytes(data))

    def pause_reading(self) -> None:
        self.paused = True

    def resume_reading(self) -> None:
        self.paused = False

    def abort(self) -> None:
        self.aborted = True

    def get_extra_info(self, name: str, default: Any = None) -> Any:
        return {"ssl_object": SslObject() if self.tls else None,
                "socket": SimpleNamespace(fileno=lambda: 42),
                "sockname": ("198.51.100.20", 40_042)}.get(name, default)


def handshakes(monkeypatch: pytest.MonkeyPatch) -> list[tuple[ssl.SSLContext, str]]:
    """The running loop's TLS upgrade, with no server: each hands back a TLS `Wire`, and is
    recorded as the context and server name it was asked for."""

    asked: list[tuple[ssl.SSLContext, str]] = []

    async def start_tls(transport: Any, protocol: Any, context: ssl.SSLContext, *,
                        server_side: bool, server_hostname: str,
                        ssl_handshake_timeout: float) -> Wire:
        assert not server_side and protocol.transport is transport
        asked.append((context, server_hostname))
        return Wire(tls=True)

    monkeypatch.setattr(asyncio.get_running_loop(), "start_tls", start_tls)
    return asked


def bout_client(host: str, *, lane_id: str = "competitor") -> Any:
    """One of the harness's bout clients of `host`, as `_open_client` makes it: the lane's
    database binding, and the verify-full context every lane is handed."""

    return round5_fanin.PostgresClient(
        lane_id=lane_id, ordinal=7,
        database={"host": host, "port": 6432, "dbname": "anti_demo",
                  "user": round5_fanin.CLIENT_ROLE, "password": PASSWORD,
                  "credential_sha256": "c" * 64,
                  "sslrootcert": "/etc/ssl/certs/ca-certificates.crt"},
        application_name=f"{round5_fanin.APP_PREFIX}-test-{lane_id}",
        ssl_context=ssl.create_default_context(),
        on_unexpected_disconnect=lambda _lane_id: None)


async def upgraded(client: Any) -> Wire:
    """Connect `client` and answer its SSLRequest as a TLS server does ('S'). The upgrade runs as
    the task the harness starts for it; returns the channel it wrote its startup message on."""

    plain = Wire(tls=False)
    client.connection_made(plain)
    assert plain.writes == [round5_fanin.SSL_REQUEST]
    client.data_received(b"S")
    for _ in range(5):
        if client.transport is not plain:
            break
        await asyncio.sleep(0)
    wire = client.transport
    assert wire is not plain and wire.tls and not wire.paused
    assert wire.writes and b"user\x00anti_demo_burst\x00" in wire.writes[0]
    return wire


def message(kind: bytes, body: bytes) -> bytes:
    """One protocol message: its type, its length, its body."""

    return kind + struct.pack("!I", len(body) + 4) + body


def authentication(code: int, data: bytes = b"") -> bytes:
    """An Authentication message: 0 is AuthenticationOk, 3 the cleartext password challenge,
    10, 11 and 12 SCRAM's three steps."""

    return message(b"R", struct.pack("!I", code) + data)


#: What a PgBouncer-style pool sends once it accepts a login: AuthenticationOk, the server's
#: parameters, its own cancellation key, and ReadyForQuery, idle.
POOL_READY = b"".join((
    authentication(0),
    *(message(b"S", name + b"\x00" + value + b"\x00") for name, value in (
        (b"client_encoding", b"UTF8"), (b"DateStyle", b"ISO, MDY"),
        (b"integer_datetimes", b"on"), (b"server_encoding", b"UTF8"),
        (b"server_version", b"16.4"), (b"standard_conforming_strings", b"on"),
        (b"TimeZone", b"UTC"))),
    message(b"K", struct.pack("!II", 321, 654)),
    message(b"Z", b"I"),
))
PASSWORD_MESSAGE = message(b"p", PASSWORD.encode() + b"\x00")
SCRAM_OFFER = authentication(10, b"SCRAM-SHA-256\x00\x00")


def refusal(client: Any) -> str:
    """The code the harness failed `client`'s login with."""

    assert client.authenticated.done()
    return str(client.authenticated.exception())


async def test_a_competitor_client_answers_the_pools_cleartext_challenge_under_require(
        fanin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    # Bout 7: AlloyDB's pool asked for the password in cleartext inside TLS, the harness refused
    # it over the unverified channel (cleartext_requires_verified_tls), and no client of the
    # competitor's address could log in. Under `require` it answers, as libpq does.
    asked = handshakes(monkeypatch)
    lines: list[str] = []
    gcp_runner.require_tls_for(None, fanin, {COMPETITOR_HOST}, report=lines.append)
    client = bout_client(COMPETITOR_HOST)
    wire = await upgraded(client)
    [(context, server_name)] = asked
    assert context.verify_mode == ssl.CERT_NONE and not context.check_hostname
    assert server_name == COMPETITOR_HOST
    assert (client.tls_verified, client.tls_mode) == (False, "require")

    client.data_received(authentication(3))
    assert wire.writes[1:] == [PASSWORD_MESSAGE]
    client.data_received(POOL_READY)
    await client.authenticated
    assert client.ready and client.backend_pid == 321 and client.fd == 42
    # The record says what the channel is: encrypted, verified by nothing, in `require` mode.
    assert client.tls_verified is False
    assert client.tls_mode == "require"
    assert client.auth_method == fanin.AUTH_CLEARTEXT
    assert (client.tls_version, client.cipher) == ("TLSv1.3", "TLS_AES_256_GCM_SHA384")

    # The bout's held-connection check asks nothing more of the channel.
    sample = asyncio.create_task(client.sample_select_one())
    await asyncio.sleep(0)
    assert wire.writes[-1] == message(b"Q", b"SELECT 1\x00")
    client.data_received(message(b"D", struct.pack("!HI", 1, 1) + b"1")
                         + message(b"C", b"SELECT 1\x00") + message(b"Z", b"I"))
    await sample
    assert not wire.aborted and lines == [f"TLS_REQUIRE_SHIM:{COMPETITOR_HOST}"]


async def test_a_competitor_client_runs_the_whole_scram_exchange_under_require(
        fanin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    handshakes(monkeypatch)
    gcp_runner.require_tls_for(None, fanin, {COMPETITOR_HOST}, report=lambda _line: None)
    client = bout_client(COMPETITOR_HOST)
    wire = await upgraded(client)
    client.data_received(SCRAM_OFFER)
    # SASLInitialResponse, the mechanism and then client-first, where the harness raised
    # scram_requires_verified_tls before.
    first = f"n,,n={fanin.CLIENT_ROLE},r={client.scram.nonce}".encode()
    assert wire.writes[1:] == [
        message(b"p", b"SCRAM-SHA-256\x00" + struct.pack("!I", len(first)) + first)]
    assert (client.tls_verified, client.auth_method) == (False, fanin.AUTH_SCRAM)
    salt = base64.b64encode(b"round5-gcp-salt").decode()
    client.data_received(authentication(
        11, f"r={client.scram.nonce}pool,s={salt},i=4096".encode()))
    assert wire.writes[-1].startswith(b"p") and b",p=" in wire.writes[-1]
    signature = base64.b64encode(client.scram.server_signature).decode()
    client.data_received(authentication(12, f"v={signature}".encode()) + POOL_READY)
    await client.authenticated
    assert client.ready and client.scram_final_verified
    assert (client.tls_verified, client.tls_mode) == (False, "require")


async def test_a_lakebase_client_logs_in_verified_exactly_as_the_harness_has_it(
        fanin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    asked = handshakes(monkeypatch)
    gcp_runner.require_tls_for(None, fanin, {COMPETITOR_HOST}, report=lambda _line: None)
    client = bout_client(LAKEBASE_HOST, lane_id="lakebase")
    wire = await upgraded(client)
    # The harness's own upgrade with the lane's verify-full context: verified, no shim's mode.
    assert asked == [(client.ssl_context, LAKEBASE_HOST)]
    assert client.tls_verified is True and not hasattr(client, "tls_mode")
    client.data_received(authentication(3))
    assert wire.writes[1:] == [PASSWORD_MESSAGE]
    client.data_received(POOL_READY)
    await client.authenticated
    assert client.ready and client.tls_verified is True
    assert client.auth_method == fanin.AUTH_CLEARTEXT


@pytest.mark.parametrize(("challenge", "code"), [
    (authentication(3), "cleartext_requires_verified_tls"),
    (SCRAM_OFFER, "scram_requires_verified_tls"),
], ids=["cleartext", "scram"])
async def test_a_client_of_any_other_host_on_an_unverified_channel_is_refused(
        fanin: Any, monkeypatch: pytest.MonkeyPatch, challenge: bytes, code: str) -> None:
    handshakes(monkeypatch)
    gcp_runner.require_tls_for(None, fanin, {COMPETITOR_HOST}, report=lambda _line: None)
    # On the very channel the shim makes for the competitor's clients: only the host differs.
    client = bout_client(OTHER_HOST)
    client.connection_made(Wire(tls=False))
    await gcp_runner.start_tls_unverified(client, fanin, gcp_runner.unverified_client_context())
    wire = client.transport
    assert (client.tls_verified, client.tls_mode, client.cipher) == (
        False, "require", "TLS_AES_256_GCM_SHA384")
    client.data_received(challenge)
    assert refusal(client) == code
    assert len(wire.writes) == 1 and wire.aborted and client.tls_verified is False


@pytest.mark.parametrize("recorded", [
    {},
    {"tls_mode": "require"},
    {"tls_version": "TLSv1.3", "cipher": "TLS_AES_256_GCM_SHA384"},
], ids=["no-upgrade", "require-without-tls", "tls-without-require"])
async def test_a_competitor_client_without_the_shims_tls_is_refused(
        fanin: Any, recorded: dict[str, str]) -> None:
    gcp_runner.require_tls_for(None, fanin, {COMPETITOR_HOST}, report=lambda _line: None)
    client = bout_client(COMPETITOR_HOST)
    plain = Wire(tls=False)
    client.connection_made(plain)
    # Past the SSLRequest on a plaintext socket. No server's answer leads here (an 'S' runs the
    # shim's upgrade), so it is made by hand: the wrap asks for both halves of the shim's
    # upgrade, the mode it records and a negotiated version and cipher, never one alone.
    client.awaiting_ssl = False
    for name, value in recorded.items():
        setattr(client, name, value)
    client.data_received(authentication(3))
    assert refusal(client) == "cleartext_requires_verified_tls"
    assert plain.writes == [fanin.SSL_REQUEST] and plain.aborted


async def test_the_flag_is_put_back_when_the_harness_refuses_a_malformed_challenge(
        fanin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    handshakes(monkeypatch)
    gcp_runner.require_tls_for(None, fanin, {COMPETITOR_HOST}, report=lambda _line: None)
    client = bout_client(COMPETITOR_HOST)
    wire = await upgraded(client)
    # A SASL offer whose mechanism list is not terminated: the harness's parse refuses it after
    # its check has read the flag as true, so the error leaves the call with the flag raised.
    client.data_received(authentication(10, b"SCRAM-SHA-256"))
    assert refusal(client) == "sasl_challenge_malformed"
    assert client.tls_verified is False and client.tls_mode == "require"
    assert len(wire.writes) == 1 and wire.aborted


# A login the server answers with an internal error, retried like a refused one (FINDINGS 79) -----

#: The codes the harness retries as AWS seals it: a login a pooler or a front door refused or
#: dropped (`round5_fanin.RETRYABLE_CONNECT_CODES`).
SEALED_RETRYABLE_CODES = frozenset({
    "postgres_error_08p01", "postgres_error_53300", "postgres_error_57p03",
    "connection_lost_before_authentication", "connect_failed"})


def server_error(sqlstate: str, text: str) -> bytes:
    """The ErrorResponse a server fails a login with: its severity, SQLSTATE and message."""

    return message(b"E", b"SFATAL\0VFATAL\0C%s\0M%s\0\0" % (sqlstate.encode(), text.encode()))


#: One lost login each, bout 8 and the fresh installation's first bout (FINDINGS 69, 79). The
#: message is made up: the harness kept no XX000's.
INTERNAL_ERROR = server_error("XX000", "internal error: pooled login failed")
REFUSED = server_error("08P01", "no more connections allowed (max_client_conn)")
LOGGED_IN = authentication(3) + POOL_READY
#: A login the server never finishes (FINDINGS 96): it answers the SSLRequest and the handshake,
#: then says nothing more. The harness reads its deadline, `CONNECT_TIMEOUT_SECONDS`, at each
#: login, so for this one it is run down to nothing: the harness's own timeout fires at once
#: rather than in 20 s, and the harness names the login as it would at 20 s.
NO_ANSWER = object()
#: A TCP connect the kernel gave up on: the socket's ETIMEDOUT, which Python raises as a
#: TimeoutError (asyncio raises a failed connect's own error when its host has one address).
TCP_TIMED_OUT = object()
#: The harness's login deadline and the pauses before a first login's retries, as AWS seals them.
SEALED_CONNECT_TIMEOUT_SECONDS = round5_fanin.CONNECT_TIMEOUT_SECONDS
SEALED_RETRY_PAUSES = round5_fanin.CONNECT_RETRY_BACKOFF_SECONDS


def scripted_logins(monkeypatch: pytest.MonkeyPatch, *answers: Any) -> list[Any]:
    """Every connect the harness makes, answered as a TLS server answers: 'S' to its SSLRequest,
    the handshake, then the next of `answers` once the harness has written its startup message,
    with no pause between the harness's tries. `NO_ANSWER` answers nothing more, and
    `TCP_TIMED_OUT` fails the connect itself. Returns the clients it was asked for, in order."""

    loop = asyncio.get_running_loop()
    pending = list(answers)
    made: list[Any] = []

    async def start_tls(transport: Any, protocol: Any, context: ssl.SSLContext, *,
                        server_side: bool, server_hostname: str,
                        ssl_handshake_timeout: float) -> Wire:
        # Delivered once the harness's upgrade has gone on to write the startup message.
        answer = pending.pop(0)
        if answer is not NO_ANSWER:
            loop.call_soon(protocol.data_received, answer)
        return Wire(tls=True)

    async def create_connection(factory: Callable[[], Any], *_args: Any,
                                **_kwargs: Any) -> tuple[Any, Any]:
        # The factory hands back the harness's own client and does nothing else.
        client = factory()
        made.append(client)
        if pending[0] is TCP_TIMED_OUT:
            pending.pop(0)
            raise OSError(errno.ETIMEDOUT, "Connect call failed")
        # One login at a time, so the next answer is this connection's.
        round5_fanin.CONNECT_TIMEOUT_SECONDS = (
            0.0 if pending[0] is NO_ANSWER else SEALED_CONNECT_TIMEOUT_SECONDS)
        client.connection_made(Wire(tls=False))
        client.data_received(b"S")
        return client.transport, client

    monkeypatch.setattr(loop, "start_tls", start_tls)
    monkeypatch.setattr(loop, "create_connection", create_connection)
    monkeypatch.setattr(round5_fanin, "CONNECT_RETRY_BACKOFF_SECONDS", (0.0, 0.0, 0.0))
    monkeypatch.setattr(round5_fanin, "RECONNECT_BACKOFF_SECONDS", (0.0,) * 6)
    monkeypatch.setattr(round5_fanin, "CONNECT_TIMEOUT_SECONDS", SEALED_CONNECT_TIMEOUT_SECONDS)
    return made


def taken_pauses(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """The pauses the harness asks for before a first login's retries, each its sealed one, in
    order; none is waited out."""

    taken: list[float] = []

    class Pauses:
        def __getitem__(self, index: int) -> float:
            taken.append(SEALED_RETRY_PAUSES[index])
            return 0.0

    monkeypatch.setattr(round5_fanin, "CONNECT_RETRY_BACKOFF_SECONDS", Pauses())
    return taken


def lane_runtime(**changes: Any) -> Any:
    """One shard of the Lakebase lane from its bell, as `execute_fanin` makes it, to hold one
    client: its database binding, and the verify-full context every lane is handed."""

    runtime = round5_fanin.LaneRuntime(
        lane_id="lakebase",
        database={"host": LAKEBASE_HOST, "port": 5432, "dbname": "anti_demo",
                  "user": round5_fanin.CLIENT_ROLE, "password": PASSWORD,
                  "credential_sha256": "c" * 64},
        observer_database={},
        application_name=f"{round5_fanin.APP_PREFIX}-test-lakebase",
        ssl_context=ssl.create_default_context(),
        target_clients=1,
        hold_window=round5_fanin.HoldWindow.local(),
        reconnect_enabled=True,
        t0_ns=time.monotonic_ns())
    for name, value in changes.items():
        setattr(runtime, name, value)
    return runtime


def test_the_shim_takes_in_exactly_the_internal_error_code_and_once(fanin: Any) -> None:
    # The harness as AWS runs it: XX000 is not a code it retries.
    assert fanin.RETRYABLE_CONNECT_CODES == SEALED_RETRYABLE_CODES
    sealed = (fanin.contract_sha256(), fanin.config_sha256(), fanin.generator_sha256(),
              fanin.capacity_model_sha256())
    gcp_runner.retry_internal_error_logins(fanin)
    assert fanin.RETRYABLE_CONNECT_CODES == SEALED_RETRYABLE_CODES | {"postgres_error_xx000"}
    assert isinstance(fanin.RETRYABLE_CONNECT_CODES, frozenset)
    gcp_runner.retry_internal_error_logins(fanin)
    assert fanin.RETRYABLE_CONNECT_CODES == SEALED_RETRYABLE_CODES | {"postgres_error_xx000"}
    # No budget moves, and none of the digests the arm seals reads the set.
    assert (fanin.MAX_RETRIES, fanin.PARTITION_RETRY_BUDGET, fanin.MAX_RETRIES_PER_CLIENT) == (
        100, 25, 3)
    assert (fanin.contract_sha256(), fanin.config_sha256(), fanin.generator_sha256(),
            fanin.capacity_model_sha256()) == sealed


async def test_a_login_answered_xx000_once_is_retried_and_the_lane_reaches_its_target(
        fanin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    # The fresh installation's first bout (FINDINGS 79): one login Lakebase's pooled endpoint
    # answered XX000, awake and fixed at 2 CU, failed the bout. Retried, it is one of the 100.
    gcp_runner.retry_internal_error_logins(fanin)
    made = scripted_logins(monkeypatch, INTERNAL_ERROR, LOGGED_IN)
    runtime = lane_runtime()

    await fanin._open_client(runtime, runtime.t0_ns)

    assert (runtime.initiated, runtime.authenticated, runtime.terminal_failures) == (1, 1, 0)
    assert runtime.retries == 1 and runtime.failure_codes == {}
    assert runtime.connection_diagnostics == [
        {"ordinal": 0, "stage": "connect_retry", "code": "postgres_error_xx000"}]
    # Retried in its slot: the lane keeps one client for it, the one that logged in.
    assert len(made) == 2 and runtime.clients == [made[1]] and made[0].transport.aborted
    assert made[1].ready and made[1].tls_verified
    # At its target, every client held, its time counted from the bell through the retry.
    assert runtime.held_now == runtime.target_clients == 1
    assert runtime.target_elapsed_ns is not None and runtime.target_elapsed_ns > 0


async def test_without_the_shim_the_same_login_is_terminal_as_aws_runs_it(
        fanin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    made = scripted_logins(monkeypatch, INTERNAL_ERROR, LOGGED_IN)
    runtime = lane_runtime()

    await fanin._open_client(runtime, runtime.t0_ns)

    assert (runtime.authenticated, runtime.terminal_failures, runtime.retries) == (0, 1, 0)
    assert runtime.failure_codes == {"postgres_error_xx000": 1}
    assert runtime.connection_diagnostics == [
        {"ordinal": 0, "stage": "connect", "code": "postgres_error_xx000"}]
    assert len(made) == 1 and runtime.target_elapsed_ns is None


async def test_a_login_that_keeps_getting_xx000_is_terminal_under_its_own_code(
        fanin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    gcp_runner.retry_internal_error_logins(fanin)
    # Past its slot's three tries, the fourth answer is terminal.
    made = scripted_logins(monkeypatch, *[INTERNAL_ERROR] * 4)
    runtime = lane_runtime()
    await fanin._open_client(runtime, runtime.t0_ns)
    assert len(made) == 4 and runtime.retries == fanin.MAX_RETRIES_PER_CLIENT == 3
    assert (runtime.authenticated, runtime.terminal_failures) == (0, 1)
    assert runtime.failure_codes == {"postgres_error_xx000": 1}
    assert [item["stage"] for item in runtime.connection_diagnostics] == [
        "connect_retry", "connect_retry", "connect_retry", "connect"]
    assert {item["code"] for item in runtime.connection_diagnostics} == {"postgres_error_xx000"}
    # With its shard's budget spent, the first answer is: XX000 has no budget of its own.
    made = scripted_logins(monkeypatch, INTERNAL_ERROR, LOGGED_IN)
    runtime = lane_runtime(retries=fanin.PARTITION_RETRY_BUDGET)
    await fanin._open_client(runtime, runtime.t0_ns)
    assert len(made) == 1 and runtime.retries == fanin.PARTITION_RETRY_BUDGET
    assert (runtime.terminal_failures, runtime.failure_codes) == (1, {"postgres_error_xx000": 1})


@pytest.mark.parametrize("shimmed", [True, False], ids=["gcp", "as-aws-runs-it"])
async def test_a_reset_held_clients_reconnect_answered_xx000_is_tried_again_on_gcp(
        fanin: Any, monkeypatch: pytest.MonkeyPatch, shimmed: bool) -> None:
    # The reconnect of a held client the server reset reads the same set (SERVER_RESET_RULE).
    if shimmed:
        gcp_runner.retry_internal_error_logins(fanin)
    made = scripted_logins(monkeypatch, LOGGED_IN, INTERNAL_ERROR, LOGGED_IN)
    runtime = lane_runtime()
    await fanin._open_client(runtime, runtime.t0_ns)
    made[0].connection_lost(ConnectionResetError("Connection reset by peer"))  # as the loop would
    await fanin._settle_reconnects([runtime])

    reconnects = [item for item in runtime.connection_diagnostics
                  if item["stage"].startswith("reconnect")]
    if shimmed:
        # Every try is a retry from the shard's budget: the one answered XX000, the one that held.
        assert (runtime.reconnected_after_reset, runtime.terminal_failures, runtime.retries) == (
            1, 0, 2)
        assert runtime.clients == [made[2]] and runtime.held_now == 1
        assert reconnects == [
            {"ordinal": 0, "stage": "reconnect_retry", "code": "postgres_error_xx000"},
            {"ordinal": 0, "stage": "reconnect", "code": "server_reset_reconnected"}]
    else:
        assert (runtime.reconnected_after_reset, runtime.terminal_failures, runtime.retries) == (
            0, 1, 1)
        assert runtime.failure_codes == {"postgres_error_xx000": 1} and len(made) == 2
        assert reconnects == [{"ordinal": 0, "stage": "reconnect", "code": "postgres_error_xx000"}]


@pytest.mark.parametrize(("shimmed", "stage"), [(True, "connect_retry"), (False, "connect")],
                         ids=["retried", "terminal"])
async def test_each_login_answered_xx000_is_journaled_once_in_the_servers_words(
        fanin: Any, monkeypatch: pytest.MonkeyPatch, shimmed: bool, stage: str) -> None:
    # FINDINGS 79: the harness keeps an ErrorResponse's SQLSTATE alone, so no XX000's message had
    # been seen. One line for each such login, naming what the harness decided; none for another
    # code; and the login's own record is the harness's, as without the journal.
    if shimmed:
        gcp_runner.retry_internal_error_logins(fanin)
    lines: list[str] = []
    gcp_runner.journal_internal_error_logins(fanin, report=lines.append)
    scripted_logins(monkeypatch, server_error("XX000", "internal error:\n\tpooled login failed"),
                    REFUSED, LOGGED_IN)
    runtime = lane_runtime()

    await fanin._open_client(runtime, runtime.t0_ns)

    assert lines == [
        f"FANIN_LOGIN_INTERNAL_ERROR:lakebase:0:{stage}:internal error: pooled login failed"]
    if shimmed:
        assert (runtime.authenticated, runtime.retries) == (1, 2)
        assert [item["code"] for item in runtime.connection_diagnostics] == [
            "postgres_error_xx000", "postgres_error_08p01"]
    else:
        assert runtime.failure_codes == {"postgres_error_xx000": 1}
        assert runtime.connection_diagnostics == [
            {"ordinal": 0, "stage": "connect", "code": "postgres_error_xx000"}]


async def test_only_an_xx000_that_fails_a_login_is_kept(
        fanin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    lines: list[str] = []
    gcp_runner.journal_internal_error_logins(fanin, report=lines.append)
    handshakes(monkeypatch)
    # A login refused under another code: nothing kept.
    refused = bout_client(LAKEBASE_HOST, lane_id="lakebase")
    await upgraded(refused)
    refused.data_received(REFUSED)
    assert refusal(refused) == "postgres_error_08p01"
    assert not hasattr(refused, "internal_error_message")
    # An XX000 to a client already logged in: the harness's handling, and nothing kept.
    held = bout_client(LAKEBASE_HOST, lane_id="lakebase")
    await upgraded(held)
    held.data_received(LOGGED_IN)
    await held.authenticated
    held.data_received(INTERNAL_ERROR)
    assert held.transport.aborted and not hasattr(held, "internal_error_message")
    # A login's XX000: its message kept on the client, the login failed under the harness's code.
    failed = bout_client(LAKEBASE_HOST, lane_id="lakebase")
    await upgraded(failed)
    failed.data_received(INTERNAL_ERROR)
    assert refusal(failed) == "postgres_error_xx000"
    assert failed.internal_error_message == "internal error: pooled login failed"
    assert lines == []  # journaled when the harness records the failed login


def test_a_journaled_message_is_one_line_of_at_most_200_characters() -> None:
    assert gcp_runner.one_line("internal error:\n\tpooler\x1b[2J lost  it\r\n") == (
        "internal error: pooler [2J lost it")
    assert gcp_runner.one_line("x" * 300) == "x" * gcp_runner.JOURNALED_MESSAGE_CHARACTERS
    assert gcp_runner.JOURNALED_MESSAGE_CHARACTERS == 200
    assert gcp_runner.server_error_fields(b"SFATAL\0VFATAL\0CXX000\0Minternal error\0\0") == {
        "S": "FATAL", "V": "FATAL", "C": "XX000", "M": "internal error"}


@pytest.mark.parametrize("half", ["line", "message"])
async def test_a_journal_that_fails_changes_nothing_about_the_login(
        fanin: Any, monkeypatch: pytest.MonkeyPatch, half: str) -> None:
    gcp_runner.retry_internal_error_logins(fanin)
    lines: list[str] = []

    def journal(line: str) -> None:
        if half == "line":
            raise OSError("the journal's socket is gone")
        lines.append(line)

    def unreadable(body: bytes) -> dict[str, str]:
        raise ValueError("an ErrorResponse the shim cannot read")

    if half == "message":
        monkeypatch.setattr(gcp_runner, "server_error_fields", unreadable)
    gcp_runner.journal_internal_error_logins(fanin, report=journal)
    scripted_logins(monkeypatch, INTERNAL_ERROR, LOGGED_IN)
    runtime = lane_runtime()

    await fanin._open_client(runtime, runtime.t0_ns)

    # The login's story is the harness's: retried under its own code, then logged in.
    assert (runtime.authenticated, runtime.retries, runtime.terminal_failures) == (1, 1, 0)
    assert runtime.connection_diagnostics == [
        {"ordinal": 0, "stage": "connect_retry", "code": "postgres_error_xx000"}]
    # A message the shim could not read still leaves its line, without the server's words.
    assert lines == ([] if half == "line"
                     else ["FANIN_LOGIN_INTERNAL_ERROR:lakebase:0:connect_retry:"])


async def test_a_lane_whose_one_retry_was_an_internal_error_verifies_on_the_server(
        fanin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    # The claim surfaces: the server's fan-in contract checks a diagnostic's shape and the lane's
    # retries against its 100, and names no code, so the lane verifies; the App's verdict on the
    # lane's public evidence agrees. Its evidence is the harness's own, from the retry above.
    from test_connection_fanin import finalize, raw_lane

    from server.manager import RunManager
    from server.models import CompetitorId

    gcp_runner.retry_internal_error_logins(fanin)
    scripted_logins(monkeypatch, INTERNAL_ERROR, LOGGED_IN)
    runtime = lane_runtime()
    await fanin._open_client(runtime, runtime.t0_ns)

    raw = raw_lane("lakebase")
    raw["retries"] = runtime.retries
    # As the parent's aggregate carries a shard's diagnostics: with the shard's index.
    raw["connection_diagnostics"] = [
        {"worker_index": 2, **item} for item in runtime.connection_diagnostics]
    lane = finalize(raw)
    assert lane.verified and lane.retries == 1 and lane.failure_codes == {}
    assert lane.connection_diagnostics == ({
        "worker_index": 2, "ordinal": 0, "stage": "connect_retry",
        "code": "postgres_error_xx000"},)
    evidence = RunManager._round_five_lane_evidence(
        lane, lane_id="lakebase", competitor=CompetitorId.ALLOYDB_POSTGRES)
    assert evidence["retries"] == 1
    assert evidence["connection_diagnostics"] == lane.connection_diagnostics
    assert RunManager._round_five_lane_valid(lane, evidence)


def test_the_entry_point_takes_in_the_codes_before_the_harness_runs(tmp_path: Path) -> None:
    # In a fresh interpreter, as the runner starts: main() widens the set of the very module the
    # harness reads it from by XX000's code and the timeout's, and wraps it for both journals,
    # before the harness's own main() runs. A timed-out login recorded there is journaled.
    script = textwrap.dedent(f"""
        import contextlib, io, json, ssl, sys
        sys.path.insert(0, {str(RUNNER)!r})
        import connection_spike_runner, gcp_runner, round5_fanin
        sealed = set(round5_fanin.RETRYABLE_CONNECT_CODES)

        def the_harness():
            codes = set(connection_spike_runner.fanin.RETRYABLE_CONNECT_CODES)
            lane = round5_fanin.LaneRuntime(
                lane_id="lakebase", database={{}}, observer_database={{}},
                application_name="probe", ssl_context=ssl.create_default_context())
            journal = io.StringIO()
            with contextlib.redirect_stderr(journal):
                lane.record_connection_diagnostic(ordinal=7, stage="connect_retry",
                                                  code="connect_timeout")
            print(json.dumps({{
                "added": sorted(codes - sealed),
                "same_module": connection_spike_runner.fanin is round5_fanin,
                "journaled": all(hasattr(item, "__wrapped__") for item in (
                    round5_fanin.PostgresClient._handle_message,
                    round5_fanin.LaneRuntime.record_connection_diagnostic)),
                "timed_out": journal.getvalue().splitlines(),
                "recorded": lane.connection_diagnostics,
            }}))
            return 0

        connection_spike_runner.main = the_harness
        gcp_runner.raise_open_files = lambda limit=0: limit
        sys.argv = ["gcp_runner.py", "QUJD"]
        raise SystemExit(gcp_runner.main())
    """)
    environment = {**os.environ, gcp_runner.PROJECT_ENVIRONMENT: PROJECT,
                   gcp_runner.POOLED_PORT_ENVIRONMENT: "6432"}
    environment.pop(gcp_runner.REQUIRE_TLS_HOSTS_ENVIRONMENT, None)
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True,
                            timeout=120, cwd=tmp_path, env=environment)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {
        "added": ["connect_timeout", "postgres_error_xx000"], "same_module": True,
        "journaled": True, "timed_out": ["FANIN_LOGIN_TIMED_OUT:lakebase:7:connect_retry"],
        "recorded": [{"ordinal": 7, "stage": "connect_retry", "code": "connect_timeout"}]}


def test_the_lakebase_wake_is_switched_off_once_and_nothing_else_moves(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # The App holds Round 5's Lakebase endpoint awake from the arm, so the harness's wait for it
    # at the bell could only add a direct login to Lakebase's clock.
    import connection_spike_runner as harness

    monkeypatch.setattr(harness, "LANE_DATABASE_WAKE_AFTER_DWELL_SECONDS",
                        harness.LANE_DATABASE_WAKE_AFTER_DWELL_SECONDS)
    lakebase = {"targets": [{"lane_id": "lakebase"}]}
    assert harness._lane_database_to_wake(lakebase, 150.0) == lakebase["targets"][0]
    others = (harness.LANE_DATABASE_WAKE_TIMEOUT_SECONDS, harness.LANE_DATABASE_WAKE_QUERY_SECONDS,
              harness.LANE_DATABASE_WAKE_TIMEOUT_CODE, harness.LANE_DATABASE_WAKE_FAILED_CODE,
              harness._wake_lane_database, harness._lane_database_to_wake)
    for _ in range(2):
        gcp_runner.switch_off_the_lakebase_wake(harness)
        assert harness.LANE_DATABASE_WAKE_AFTER_DWELL_SECONDS == math.inf
        # Read on every call, so no dwell an armed card allows (180 s) names the lane.
        for dwell in (30.0, 150.0, 180.0):
            assert harness._lane_database_to_wake(lakebase, dwell) is None
    assert (harness.LANE_DATABASE_WAKE_TIMEOUT_SECONDS, harness.LANE_DATABASE_WAKE_QUERY_SECONDS,
            harness.LANE_DATABASE_WAKE_TIMEOUT_CODE, harness.LANE_DATABASE_WAKE_FAILED_CODE,
            harness._wake_lane_database, harness._lane_database_to_wake) == others


def test_the_entry_point_switches_the_lakebase_wake_off_in_the_resident_agent(
        tmp_path: Path) -> None:
    # The resident agent releases its lane's workers itself, so it is the process that reads the
    # step's threshold, each time a lane is released (`_lane_database_to_wake`). In a fresh
    # interpreter started as the unit starts the agent, main() has moved it in the very module the
    # agent runs before the harness's own main() runs.
    script = textwrap.dedent(f"""
        import json, sys
        sys.path.insert(0, {str(RUNNER)!r})
        import connection_spike_runner, gcp_runner

        def the_harness():
            lakebase = {{"targets": [{{"lane_id": "lakebase"}}]}}
            print(json.dumps({{
                "agent": sys.argv[1:3],
                "threshold": repr(connection_spike_runner.LANE_DATABASE_WAKE_AFTER_DWELL_SECONDS),
                "woken": connection_spike_runner._lane_database_to_wake(lakebase, 150.0),
            }}))
            return 0

        connection_spike_runner.main = the_harness
        gcp_runner.raise_open_files = lambda limit=0: limit
        gcp_runner.attest = lambda lane_id: None
        sys.argv = ["gcp_runner.py", "--resident-agent", "lakebase", "0",
                    "pubsub://example-project/lad-test-r5-runner-1-pull", "control"]
        raise SystemExit(gcp_runner.main())
    """)
    environment = {**os.environ, gcp_runner.PROJECT_ENVIRONMENT: PROJECT,
                   gcp_runner.POOLED_PORT_ENVIRONMENT: "6432"}
    environment.pop(gcp_runner.REQUIRE_TLS_HOSTS_ENVIRONMENT, None)
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True,
                            timeout=120, cwd=tmp_path, env=environment)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {
        "agent": ["--resident-agent", "lakebase"], "threshold": "inf", "woken": None}


def test_a_spawned_fan_in_worker_takes_in_the_codes_too(tmp_path: Path) -> None:
    # The bout's logins are made in the fan-in workers: spawned interpreters (multiprocessing's
    # "spawn") that run gcp_runner.py again as __mp_main__ before they import the harness, as the
    # Azure runner's test shows for its stand-ins. A worker that missed the shims would fail its
    # lane on one XX000, or one login that timed out, however the parent was set up.
    (tmp_path / "probe.py").write_text(textwrap.dedent("""
        def what_the_worker_retries(results):
            try:
                import contextlib, io, ssl
                import connection_spike_runner
                import round5_fanin
                lane = round5_fanin.LaneRuntime(
                    lane_id="competitor", database={}, observer_database={},
                    application_name="probe", ssl_context=ssl.create_default_context())
                journal = io.StringIO()
                with contextlib.redirect_stderr(journal):
                    lane.record_connection_diagnostic(ordinal=3, stage="reconnect_retry",
                                                      code="connect_timeout")
                results.put({
                    "codes": sorted(round5_fanin.RETRYABLE_CONNECT_CODES),
                    "same_module": connection_spike_runner.fanin is round5_fanin,
                    "journaled": all(hasattr(item, "__wrapped__") for item in (
                        round5_fanin.PostgresClient._handle_message,
                        round5_fanin.LaneRuntime.record_connection_diagnostic)),
                    "timed_out": journal.getvalue().splitlines(),
                })
            except Exception as error:
                results.put({"error": type(error).__name__})
    """))
    driver = tmp_path / "driver.py"
    driver.write_text(textwrap.dedent(f"""
        import importlib.util, json, multiprocessing, sys, types
        path = {str(RUNNER / "gcp_runner.py")!r}
        spec = importlib.util.spec_from_file_location("gcp_runner", path)
        runner = importlib.util.module_from_spec(spec)
        sys.modules["gcp_runner"] = runner  # its dataclasses look their module up there
        spec.loader.exec_module(runner)
        # What `python3 -I gcp_runner.py` leaves as __main__, short of running the harness.
        main = types.ModuleType("__main__")
        main.__file__ = path
        sys.modules["__main__"] = main
        sys.path.append({str(tmp_path)!r})
        import probe
        context = multiprocessing.get_context("spawn")
        results = context.Queue()
        worker = context.Process(target=probe.what_the_worker_retries, args=(results,))
        worker.start()
        print(json.dumps(results.get(timeout=60)))
        worker.join(60)
    """))
    environment = {**os.environ, gcp_runner.PROJECT_ENVIRONMENT: PROJECT}
    environment.pop(gcp_runner.REQUIRE_TLS_HOSTS_ENVIRONMENT, None)
    result = subprocess.run([sys.executable, "-I", str(driver)], capture_output=True, text=True,
                            timeout=180, cwd=tmp_path, env=environment)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {
        "codes": sorted(SEALED_RETRYABLE_CODES | {"postgres_error_xx000", "connect_timeout"}),
        "same_module": True, "journaled": True,
        "timed_out": ["FANIN_LOGIN_TIMED_OUT:competitor:3:reconnect_retry"]}


# A login that times out, retried like a refused one on a new connection (FINDINGS 96) ------------
#
# The entry point and every spawned worker take this code in beside XX000's: the two tests above.


def test_the_shim_takes_in_exactly_the_timeout_code_and_once(fanin: Any) -> None:
    # The harness as AWS runs it: a login that times out is not one it retries. It names one so
    # whether its own deadline ran out (asyncio's TimeoutError) or the kernel gave up on the
    # connect (ETIMEDOUT, which Python raises as a TimeoutError).
    assert fanin.RETRYABLE_CONNECT_CODES == SEALED_RETRYABLE_CODES
    assert {fanin._connect_failure_code(TimeoutError()),
            fanin._connect_failure_code(OSError(errno.ETIMEDOUT, "Connect call failed"))} == {
        gcp_runner.TIMED_OUT_LOGIN_CODE} == {"connect_timeout"}
    sealed = (fanin.contract_sha256(), fanin.config_sha256(), fanin.generator_sha256(),
              fanin.capacity_model_sha256())
    gcp_runner.retry_timed_out_logins(fanin)
    assert fanin.RETRYABLE_CONNECT_CODES == SEALED_RETRYABLE_CODES | {"connect_timeout"}
    assert isinstance(fanin.RETRYABLE_CONNECT_CODES, frozenset)
    gcp_runner.retry_timed_out_logins(fanin)
    assert fanin.RETRYABLE_CONNECT_CODES == SEALED_RETRYABLE_CODES | {"connect_timeout"}
    # Beside XX000's, the harness's own five kept.
    gcp_runner.retry_internal_error_logins(fanin)
    assert fanin.RETRYABLE_CONNECT_CODES == SEALED_RETRYABLE_CODES | {
        "connect_timeout", "postgres_error_xx000"}
    # No budget and no deadline moves, and none of the digests the arm seals reads the set.
    assert (fanin.MAX_RETRIES, fanin.PARTITION_RETRY_BUDGET, fanin.MAX_RETRIES_PER_CLIENT) == (
        100, 25, 3)
    assert fanin.PARTITION_RETRY_BUDGET * fanin.WORKER_COUNT == fanin.MAX_RETRIES
    assert fanin.CONNECT_TIMEOUT_SECONDS == SEALED_CONNECT_TIMEOUT_SECONDS == 20.0
    assert (fanin.contract_sha256(), fanin.config_sha256(), fanin.generator_sha256(),
            fanin.capacity_model_sha256()) == sealed


@pytest.mark.parametrize("timed_out", [NO_ANSWER, TCP_TIMED_OUT],
                         ids=["unfinished-at-the-deadline", "connect-timed-out"])
async def test_a_login_that_times_out_once_is_retried_and_the_lane_reaches_its_target(
        fanin: Any, monkeypatch: pytest.MonkeyPatch, timed_out: object) -> None:
    # FINDINGS 96: one login of a bout's 10,000 was still unfinished at the harness's 20 s, and
    # that one failed the bout. Retried, it is one of the 100: the slot's first pause, then a new
    # client on a connection of its own, which logs in.
    gcp_runner.retry_timed_out_logins(fanin)
    made = scripted_logins(monkeypatch, timed_out, LOGGED_IN)
    pauses = taken_pauses(monkeypatch)
    runtime = lane_runtime()

    await fanin._open_client(runtime, runtime.t0_ns)

    assert (runtime.initiated, runtime.authenticated, runtime.terminal_failures) == (1, 1, 0)
    assert runtime.retries == 1 and runtime.failure_codes == {}
    assert runtime.connection_diagnostics == [
        {"ordinal": 0, "stage": "connect_retry", "code": "connect_timeout"}]
    assert pauses == [SEALED_RETRY_PAUSES[0]] == [0.05]
    # Retried in its slot: the timed-out client closed (its socket, if it had one, aborted), and
    # the lane keeps one client for the slot, the new one, on a new connection.
    first = made[0].transport
    assert made[0].intentional_close and (first is None or first.aborted)
    assert len(made) == 2 and runtime.clients == [made[1]] and made[1].transport is not first
    assert made[1].ready and made[1].tls_verified
    # At its target, every client held, its time counted from the bell through the retry.
    assert runtime.held_now == runtime.target_clients == 1
    assert runtime.target_elapsed_ns is not None and runtime.target_elapsed_ns > 0


async def test_without_the_shim_a_login_that_times_out_is_terminal_as_aws_runs_it(
        fanin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    made = scripted_logins(monkeypatch, NO_ANSWER, LOGGED_IN)
    runtime = lane_runtime()

    await fanin._open_client(runtime, runtime.t0_ns)

    assert (runtime.authenticated, runtime.terminal_failures, runtime.retries) == (0, 1, 0)
    assert runtime.failure_codes == {"connect_timeout": 1}
    assert runtime.connection_diagnostics == [
        {"ordinal": 0, "stage": "connect", "code": "connect_timeout"}]
    assert len(made) == 1 and runtime.target_elapsed_ns is None


async def test_a_login_that_keeps_timing_out_is_terminal_under_its_own_code(
        fanin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    gcp_runner.retry_timed_out_logins(fanin)
    # Past its slot's three tries, after the slot's three pauses, the fourth timeout is terminal.
    made = scripted_logins(monkeypatch, *[NO_ANSWER] * 4)
    pauses = taken_pauses(monkeypatch)
    runtime = lane_runtime()
    await fanin._open_client(runtime, runtime.t0_ns)
    assert len(made) == 4 and runtime.retries == fanin.MAX_RETRIES_PER_CLIENT == 3
    assert pauses == list(SEALED_RETRY_PAUSES) == [0.05, 0.2, 0.5]
    assert (runtime.authenticated, runtime.terminal_failures) == (0, 1)
    assert runtime.failure_codes == {"connect_timeout": 1}
    assert [item["stage"] for item in runtime.connection_diagnostics] == [
        "connect_retry", "connect_retry", "connect_retry", "connect"]
    assert {item["code"] for item in runtime.connection_diagnostics} == {"connect_timeout"}
    # A refusal and a timeout are one kind in a slot: they share its three tries and its pauses.
    made = scripted_logins(monkeypatch, REFUSED, NO_ANSWER, REFUSED, NO_ANSWER)
    pauses = taken_pauses(monkeypatch)
    runtime = lane_runtime()
    await fanin._open_client(runtime, runtime.t0_ns)
    assert len(made) == 4 and runtime.retries == 3 and pauses == [0.05, 0.2, 0.5]
    assert [item["code"] for item in runtime.connection_diagnostics] == [
        "postgres_error_08p01", "connect_timeout", "postgres_error_08p01", "connect_timeout"]
    assert (runtime.terminal_failures, runtime.failure_codes) == (1, {"connect_timeout": 1})
    # With its shard's budget spent, the first timeout is terminal: a timeout has no budget of its
    # own.
    made = scripted_logins(monkeypatch, NO_ANSWER, LOGGED_IN)
    runtime = lane_runtime(retries=fanin.PARTITION_RETRY_BUDGET)
    await fanin._open_client(runtime, runtime.t0_ns)
    assert len(made) == 1 and runtime.retries == fanin.PARTITION_RETRY_BUDGET
    assert (runtime.terminal_failures, runtime.failure_codes) == (1, {"connect_timeout": 1})


@pytest.mark.parametrize("shimmed", [True, False], ids=["gcp", "as-aws-runs-it"])
async def test_a_reset_held_clients_reconnect_that_times_out_is_tried_again_on_gcp(
        fanin: Any, monkeypatch: pytest.MonkeyPatch, shimmed: bool) -> None:
    # The reconnect of a held client the server reset reads the same set (SERVER_RESET_RULE).
    if shimmed:
        gcp_runner.retry_timed_out_logins(fanin)
    made = scripted_logins(monkeypatch, LOGGED_IN, NO_ANSWER, LOGGED_IN)
    runtime = lane_runtime()
    await fanin._open_client(runtime, runtime.t0_ns)
    made[0].connection_lost(ConnectionResetError("Connection reset by peer"))  # as the loop would
    await fanin._settle_reconnects([runtime])

    reconnects = [item for item in runtime.connection_diagnostics
                  if item["stage"].startswith("reconnect")]
    if shimmed:
        # Every try is a retry from the shard's budget: the one that timed out, the one that held.
        assert (runtime.reconnected_after_reset, runtime.terminal_failures, runtime.retries) == (
            1, 0, 2)
        assert runtime.clients == [made[2]] and runtime.held_now == 1
        assert reconnects == [
            {"ordinal": 0, "stage": "reconnect_retry", "code": "connect_timeout"},
            {"ordinal": 0, "stage": "reconnect", "code": "server_reset_reconnected"}]
    else:
        assert (runtime.reconnected_after_reset, runtime.terminal_failures, runtime.retries) == (
            0, 1, 1)
        assert runtime.failure_codes == {"connect_timeout": 1} and len(made) == 2
        assert reconnects == [{"ordinal": 0, "stage": "reconnect", "code": "connect_timeout"}]


@pytest.mark.parametrize(("shimmed", "stage"), [(True, "connect_retry"), (False, "connect")],
                         ids=["retried", "terminal"])
async def test_each_login_that_times_out_is_journaled_once(
        fanin: Any, monkeypatch: pytest.MonkeyPatch, shimmed: bool, stage: str) -> None:
    # The harness keeps a timed-out login's code alone, in at most 16 diagnostics a lane. One line
    # for each such login, naming what the harness decided; none for another code; and the login's
    # own record is the harness's, as without the journal.
    if shimmed:
        gcp_runner.retry_timed_out_logins(fanin)
    lines: list[str] = []
    gcp_runner.journal_timed_out_logins(fanin, report=lines.append)
    scripted_logins(monkeypatch, NO_ANSWER, REFUSED, LOGGED_IN)
    runtime = lane_runtime()

    await fanin._open_client(runtime, runtime.t0_ns)

    assert lines == [f"FANIN_LOGIN_TIMED_OUT:lakebase:0:{stage}"]
    if shimmed:
        assert (runtime.authenticated, runtime.retries) == (1, 2)
        assert [item["code"] for item in runtime.connection_diagnostics] == [
            "connect_timeout", "postgres_error_08p01"]
    else:
        assert runtime.failure_codes == {"connect_timeout": 1}
        assert runtime.connection_diagnostics == [
            {"ordinal": 0, "stage": "connect", "code": "connect_timeout"}]


async def test_the_two_journals_each_keep_to_their_own_code(
        fanin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    # As the entry point and each worker wrap the harness, in that order: an XX000 is journaled in
    # the server's words, a timeout on its own line, each once, and the slot's story is the
    # harness's: two retries from its three, then logged in.
    lines: list[str] = []
    gcp_runner.retry_internal_error_logins(fanin)
    gcp_runner.journal_internal_error_logins(fanin, report=lines.append)
    gcp_runner.retry_timed_out_logins(fanin)
    gcp_runner.journal_timed_out_logins(fanin, report=lines.append)
    scripted_logins(monkeypatch, INTERNAL_ERROR, NO_ANSWER, LOGGED_IN)
    runtime = lane_runtime()

    await fanin._open_client(runtime, runtime.t0_ns)

    assert lines == [
        "FANIN_LOGIN_INTERNAL_ERROR:lakebase:0:connect_retry:internal error: pooled login failed",
        "FANIN_LOGIN_TIMED_OUT:lakebase:0:connect_retry"]
    assert (runtime.authenticated, runtime.retries, runtime.terminal_failures) == (1, 2, 0)
    assert runtime.connection_diagnostics == [
        {"ordinal": 0, "stage": "connect_retry", "code": "postgres_error_xx000"},
        {"ordinal": 0, "stage": "connect_retry", "code": "connect_timeout"}]


async def test_a_timeout_journal_that_fails_changes_nothing_about_the_login(
        fanin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    gcp_runner.retry_timed_out_logins(fanin)

    def journal(line: str) -> None:
        raise OSError("the journal's socket is gone")

    gcp_runner.journal_timed_out_logins(fanin, report=journal)
    scripted_logins(monkeypatch, NO_ANSWER, LOGGED_IN)
    runtime = lane_runtime()

    await fanin._open_client(runtime, runtime.t0_ns)

    # The login's story is the harness's: retried under its own code, then logged in.
    assert (runtime.authenticated, runtime.retries, runtime.terminal_failures) == (1, 1, 0)
    assert runtime.connection_diagnostics == [
        {"ordinal": 0, "stage": "connect_retry", "code": "connect_timeout"}]


async def test_a_lane_whose_one_retry_was_a_timeout_verifies_on_the_server(
        fanin: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    # The claim surfaces: the server's fan-in contract checks a diagnostic's shape and the lane's
    # retries against its 100, and names no code, so the lane verifies, and the App's verdict on
    # the lane's public evidence agrees. One retry past the 100 fails, whatever the codes.
    from test_connection_fanin import finalize, raw_lane

    from server.manager import RunManager
    from server.models import CompetitorId

    gcp_runner.retry_timed_out_logins(fanin)
    scripted_logins(monkeypatch, NO_ANSWER, LOGGED_IN)
    runtime = lane_runtime()
    await fanin._open_client(runtime, runtime.t0_ns)

    raw = raw_lane("lakebase")
    raw["retries"] = runtime.retries
    # As the parent's aggregate carries a shard's diagnostics: with the shard's index.
    raw["connection_diagnostics"] = [
        {"worker_index": 3, **item} for item in runtime.connection_diagnostics]
    lane = finalize(raw)
    assert lane.verified and lane.retries == 1 and lane.failure_codes == {}
    assert lane.connection_diagnostics == ({
        "worker_index": 3, "ordinal": 0, "stage": "connect_retry", "code": "connect_timeout"},)
    evidence = RunManager._round_five_lane_evidence(
        lane, lane_id="lakebase", competitor=CompetitorId.ALLOYDB_POSTGRES)
    assert evidence["retries"] == 1
    assert evidence["connection_diagnostics"] == lane.connection_diagnostics
    assert RunManager._round_five_lane_valid(lane, evidence)
    over = finalize({**raw, "retries": fanin.MAX_RETRIES + 1})
    assert not over.verified
    assert not RunManager._round_five_lane_valid(over, RunManager._round_five_lane_evidence(
        over, lane_id="lakebase", competitor=CompetitorId.ALLOYDB_POSTGRES))


# The control plane's connections, kept between the harness's calls (FINDINGS 65) ----------------

#: The lane's control DSN as the App publishes it, and as it republishes it with a new password: a
#: documentation host, and passwords no journal line may carry. Put together from its parts, as
#: the other editions' tests build theirs: no connection string stands whole in this file.
CONTROL_ROLE_SUFFIX = "0123"
OLD_CONTROL_PASSWORD, NEW_CONTROL_PASSWORD = "old-control-secret", "new-control-secret"
DSN = (f"postgresql://anti_demo_r5_lakebase_{CONTROL_ROLE_SUFFIX}:{OLD_CONTROL_PASSWORD}"
       "@coordination.example.test:5432/anti_demo?sslmode=verify-full")
ROTATED_DSN = DSN.replace(OLD_CONTROL_PASSWORD, NEW_CONTROL_PASSWORD)


class OperationalError(Exception):
    """psycopg's, as a connect that failed raises it."""


class Connection:
    """A psycopg connection as the control plane uses one, ended by a ``with`` block as psycopg
    ends it: rolled back after an error, committed otherwise, then closed."""

    def __init__(self, number: int, dsn: str, events: list[tuple[str, int]]) -> None:
        self.number, self.dsn, self.events = number, dsn, events
        self.closed = self.broken = False
        self.info = SimpleNamespace(transaction_status=pq.TransactionStatus.IDLE)
        self.prepare_threshold: int | None = 5
        self.ended: list[str] = []

    def __enter__(self) -> Connection:
        return self

    def __exit__(self, exc_type: Any, *_exc: Any) -> None:
        if self.closed:
            return
        self.ended.append("rolled back" if exc_type else "committed")
        self.close()

    def close(self) -> None:
        self.closed = True

    def execute(self, statement: str) -> None:
        assert not self.closed, "a statement on a closed connection"
        self.events.append(("statement", self.number))


class ControlPlane:
    """The harness's three control-plane calls, each connecting as the sealed ones do (``with
    psycopg.connect(control_dsn, autocommit=True) as connection:``), on a scripted coordination
    database, with the shim's wraps made in main()'s order: timed, their connects tried again,
    their connections kept. `events` is the database's view, in order: each connection opened,
    proved and used. A proof answers each of `answers` in turn (raising an exception it holds),
    then True; a connect raises each of `failures` first."""

    def __init__(self) -> None:
        self.opened: list[Connection] = []
        self.events: list[tuple[str, int]] = []
        self.failures: list[BaseException] = []
        self.answers: list[bool | BaseException] = []
        self.lines: list[str] = []
        self.now = 0.0
        self.pid = 4242
        real = SimpleNamespace(__name__="psycopg", connect=self._connect,
                               OperationalError=OperationalError)
        self.harness = SimpleNamespace(
            psycopg=real, **dict.fromkeys(gcp_runner.CONTROL_PLANE_CALLS, self._call))
        gcp_runner.time_the_control_plane(self.harness, clock=lambda: self.now,
                                          report=self.lines.append)
        gcp_runner.retry_control_plane_connects(self.harness, sleep=lambda _seconds: None,
                                                report=self.lines.append)
        gcp_runner.keep_control_plane_connections(
            self.harness, clock=lambda: self.now, report=self.lines.append, prove=self._prove,
            getpid=lambda: self.pid)

    def _connect(self, dsn: str, **_kwargs: Any) -> Connection:
        if self.failures:
            raise self.failures.pop(0)
        connection = Connection(len(self.opened), dsn, self.events)
        self.opened.append(connection)
        self.events.append(("opened", connection.number))
        return connection

    def _prove(self, connection: Connection) -> bool:
        self.events.append(("proved", connection.number))
        answer = self.answers.pop(0) if self.answers else True
        if isinstance(answer, BaseException):
            raise answer
        return answer

    def _call(self, dsn: str, *, fail: BaseException | None = None,
              leave: Callable[[Connection], None] | None = None,
              inside: Callable[[], None] | None = None) -> Connection:
        with self.harness.psycopg.connect(dsn, autocommit=True) as connection:
            connection.execute("SELECT 1")
            if inside is not None:
                inside()
            if leave is not None:
                leave(connection)
            if fail is not None:
                raise fail
        return connection

    def heartbeat(self, dsn: str = DSN, **kwargs: Any) -> Connection:
        """One heartbeat's write, as the agent's `publish` makes it."""

        return self.harness._write_resident_event(dsn, **kwargs)


def test_two_control_plane_calls_in_a_row_ride_one_connection_proved_before_reuse() -> None:
    # FINDINGS 65: a NEW connection to a Lakebase endpoint on Google Cloud stalls now and then for
    # seconds (heartbeat writes of 2 to 30 s), an established one never did, and the harness
    # opened one for every call.
    rig = ControlPlane()
    written = rig.harness._write_resident_event(DSN)
    numbered = rig.harness._last_resident_event_sequence(DSN)
    classified = rig.harness._resident_event_disposition(DSN)
    # The block is handed the real connection, and it stays open between the calls.
    assert written is numbered is classified is rig.opened[0]
    assert not written.closed and written.ended == []
    assert rig.events == [("opened", 0), ("statement", 0),
                          ("proved", 0), ("statement", 0),
                          ("proved", 0), ("statement", 0)]
    # Unprepared, as every per-call connection's statements were: none ran one five times.
    assert written.prepare_threshold is None
    assert rig.lines == []


def test_a_block_that_raises_closes_its_connection_and_the_next_call_opens_another() -> None:
    rig = ControlPlane()
    error = RuntimeError("resident_runner_event_conflict")
    with pytest.raises(RuntimeError) as raised:
        rig.heartbeat(fail=error)
    assert raised.value is error  # unchanged
    first = rig.opened[0]
    assert first.closed and first.ended == ["rolled back"]  # psycopg's own exit, then closed
    second = rig.heartbeat()
    assert second is rig.opened[1] and rig.heartbeat() is second
    assert ("proved", 0) not in rig.events and rig.lines == []


def in_a_transaction(connection: Connection) -> None:
    connection.info.transaction_status = pq.TransactionStatus.INTRANS


def in_a_failed_transaction(connection: Connection) -> None:
    connection.info.transaction_status = pq.TransactionStatus.INERROR


def broken(connection: Connection) -> None:
    connection.closed = connection.broken = True


@pytest.mark.parametrize(("leave", "ended"), [
    (in_a_transaction, ["committed"]),
    (in_a_failed_transaction, ["committed"]),
    (broken, []),
], ids=["in-a-transaction", "in-a-failed-transaction", "broken"])
def test_a_connection_left_other_than_idle_is_closed_not_kept(
        leave: Callable[[Connection], None], ended: list[str]) -> None:
    rig = ControlPlane()
    first = rig.heartbeat(leave=leave)
    # Ended as psycopg's exit ends a clean block (a transaction committed), then closed.
    assert first.closed and first.ended == ended
    second = rig.heartbeat()
    assert second is rig.opened[1] and rig.heartbeat() is second
    assert ("proved", 0) not in rig.events


def test_a_dead_kept_connection_is_replaced_and_the_journal_says_dead() -> None:
    rig = ControlPlane()
    first = rig.heartbeat()
    rig.now, rig.answers = 42.0, [False]  # its select 1 failed, or had no answer in time
    rig.failures.append(OperationalError("SSL connection has been closed unexpectedly"))
    second = rig.heartbeat()
    assert first.closed and second is rig.opened[1] and not second.closed
    assert rig.events[-3:] == [("proved", 0), ("opened", 1), ("statement", 1)]
    # Replaced through the retrying connect, and journaled with neither host nor credential.
    assert rig.lines == [
        "CONTROL_DB_CONNECTION_REPLACED:dead:42.0",
        "CONTROL_DB_CONNECT_RETRY:1:SSL connection has been closed unexpectedly"]
    # A proof that raised is as dead; so is a connection psycopg already reads closed, unproved.
    rig.answers = [OperationalError("consuming input failed: server closed the connection")]
    third = rig.heartbeat()
    third.closed = True
    fourth = rig.heartbeat()
    assert second.closed and fourth is rig.opened[3] and ("proved", 2) not in rig.events
    assert rig.lines[2:] == ["CONTROL_DB_CONNECTION_REPLACED:dead:0.0"] * 2


def test_an_aged_kept_connection_is_replaced_unproved_and_the_journal_says_aged() -> None:
    # Twenty minutes: Cloud NAT's idle timeout for an established TCP connection, which the
    # installation's NAT keeps, so no kept connection is lent after its mapping could lapse.
    assert gcp_runner.CONTROL_CONNECTION_MAX_AGE_SECONDS == 20 * 60
    rig = ControlPlane()
    first = rig.heartbeat()
    rig.now = gcp_runner.CONTROL_CONNECTION_MAX_AGE_SECONDS - 0.5
    assert rig.heartbeat() is first
    rig.now = gcp_runner.CONTROL_CONNECTION_MAX_AGE_SECONDS
    second = rig.heartbeat()
    assert second is rig.opened[1] and first.closed
    assert rig.events.count(("proved", 0)) == 1  # closed at its age, not proved again
    assert rig.lines == ["CONTROL_DB_CONNECTION_REPLACED:aged:1200.0"]


def test_a_republished_dsn_replaces_the_kept_connection_and_the_journal_says_rotated() -> None:
    rig = ControlPlane()
    first = rig.heartbeat(DSN)
    rig.now = 7.5
    second = rig.heartbeat(ROTATED_DSN)
    assert first.closed and second.dsn == ROTATED_DSN and ("proved", 0) not in rig.events
    assert rig.heartbeat(ROTATED_DSN) is second
    assert rig.lines == ["CONTROL_DB_CONNECTION_REPLACED:rotated:7.5"]
    for never in ("old-control-secret", "new-control-secret", "coordination.example.test",
                  "anti_demo_r5_lakebase"):
        assert all(never not in line for line in rig.lines), never


def test_each_thread_keeps_a_connection_of_its_own() -> None:
    # The agent's calls run on its loop's executor threads, more than one at a time, and a psycopg
    # connection must never serve two threads at once.
    rig = ControlPlane()
    mine = [rig.heartbeat(), rig.heartbeat()]
    theirs: list[Connection] = []
    worker = threading.Thread(target=lambda: theirs.extend((rig.heartbeat(), rig.heartbeat())))
    worker.start()
    worker.join()
    assert mine[0] is mine[1] and theirs[0] is theirs[1] and mine[0] is not theirs[0]
    assert rig.opened == [mine[0], theirs[0]] and not any(c.closed for c in rig.opened)
    assert rig.heartbeat() is mine[0]


def test_a_kept_connection_is_never_used_or_closed_from_another_process() -> None:
    rig = ControlPlane()
    parents = rig.heartbeat()
    rig.pid = 4343  # this thread, in a forked child, still holding the parent's connection
    childs = rig.heartbeat()
    # Neither proved nor closed here: a statement or a close would land in the parent's session.
    assert childs is rig.opened[1] and not parents.closed and ("proved", 0) not in rig.events
    assert rig.lines == ["CONTROL_DB_CONNECTION_REPLACED:inherited:0.0"]
    assert rig.heartbeat() is childs


def test_outside_a_control_plane_call_connect_is_the_retrying_one_as_before() -> None:
    rig = ControlPlane()
    rig.failures.append(OperationalError("SSL connection has been closed unexpectedly"))
    with rig.harness.psycopg.connect(DSN, autocommit=True) as connection:
        assert connection is rig.opened[0]
    assert connection.closed and connection.ended == ["committed"]
    assert rig.lines == ["CONTROL_DB_CONNECT_RETRY:1:SSL connection has been closed unexpectedly"]
    # The mark is the thread's: a connect from another thread during a call is psycopg's own.
    beside: list[Any] = []

    def connect_beside() -> None:
        worker = threading.Thread(target=lambda: beside.append(
            rig.harness.psycopg.connect(DSN, autocommit=True)))
        worker.start()
        worker.join()

    kept = rig.heartbeat(inside=connect_beside)
    assert kept is rig.opened[1] and beside == [rig.opened[2]]
    # And the mark comes down with a call that raised.
    with pytest.raises(RuntimeError, match="refused"):
        rig.heartbeat(fail=RuntimeError("refused"))
    assert rig.harness.psycopg.connect(DSN, autocommit=True) is rig.opened[3]


def test_a_slow_control_plane_call_is_still_journaled_by_name() -> None:
    rig = ControlPlane()

    def slow() -> None:
        rig.now += 2.5

    slowest = rig.heartbeat(inside=slow)
    assert rig.lines == ["CONTROL_DB_SLOW:_write_resident_event:2.500"]
    assert rig.heartbeat() is slowest


def test_keeping_needs_the_retrying_stand_in_and_main_makes_the_wraps_in_that_order() -> None:
    bare = SimpleNamespace(psycopg=SimpleNamespace(connect=lambda *_args, **_kwargs: None))
    with pytest.raises(RuntimeError, match="retried before they are kept"):
        gcp_runner.keep_control_plane_connections(bare)
    source = inspect.getsource(gcp_runner.main)
    made = [source.index(f"{name}(connection_spike_runner)") for name in (
        "time_the_control_plane", "retry_control_plane_connects",
        "keep_control_plane_connections")]
    assert made == sorted(made)


def test_the_harness_uses_a_control_plane_connection_only_for_one_cursor_in_a_with() -> None:
    # What the lent connection stands in for. Every psycopg.connect in the harness's own module is
    # one of the three calls', each the target of a `with` whose block opens one cursor; the
    # lanes' connections go through external_io's AsyncConnection.connect, never through here.
    import connection_spike_runner as harness

    assert inspect.getsource(harness).count("psycopg.connect(") == len(
        gcp_runner.CONTROL_PLANE_CALLS)
    for name in gcp_runner.CONTROL_PLANE_CALLS:
        source = inspect.getsource(getattr(harness, name))
        assert "with psycopg.connect(control_dsn, autocommit=True) as connection:" in source, name
        assert re.findall(r"\bconnection\.(\w+)", source) == ["cursor"], name


def test_a_control_plane_connect_that_fails_in_passing_is_tried_again() -> None:
    # The Azure runner's test, on this shim: what keeping its connections stands on is unchanged.
    failures: list[BaseException] = [
        OperationalError("SSL connection has been closed unexpectedly")]
    connected: list[tuple[Any, ...]] = []

    def connect(*args: Any, **kwargs: Any) -> str:
        connected.append((args, kwargs))
        if failures:
            raise failures.pop(0)
        return "connection"

    errors = SimpleNamespace(InsufficientPrivilege=type("InsufficientPrivilege", (Exception,), {}))
    real = SimpleNamespace(__name__="psycopg", connect=connect, OperationalError=OperationalError,
                           errors=errors)
    fake = SimpleNamespace(psycopg=real)
    lines: list[str] = []
    slept: list[float] = []
    gcp_runner.retry_control_plane_connects(fake, sleep=slept.append, report=lines.append)
    assert fake.psycopg.connect("dsn", autocommit=True) == "connection"
    assert connected == [(("dsn",), {"autocommit": True})] * 2 and slept == [0.5]
    assert lines == ["CONTROL_DB_CONNECT_RETRY:1:SSL connection has been closed unexpectedly"]
    assert fake.psycopg.errors is errors and fake.psycopg.OperationalError is OperationalError
    failures.extend(OperationalError(f"down {n}") for n in range(3))
    with pytest.raises(OperationalError, match="down 2"):
        fake.psycopg.connect("dsn")
    assert slept == [0.5, 0.5, 1.0]
    failures.append(ValueError("not a connect failure"))
    with pytest.raises(ValueError):
        fake.psycopg.connect("dsn")
    assert slept == [0.5, 0.5, 1.0]


class Pgconn:
    """libpq's connection as psycopg wraps it (`psycopg.pq.PGconn`), scripted: its query sent
    after `unflushed` short flushes, busy for `busy` reads, then answering `results` and left in
    `status`; `fails` names the call that fails, as libpq's do on a connection the server
    closed."""

    socket = 7

    def __init__(self, *, unflushed: int = 0, busy: int = 1,
                 results: tuple[pq.ExecStatus, ...] = (pq.ExecStatus.TUPLES_OK,),
                 status: pq.TransactionStatus = pq.TransactionStatus.IDLE,
                 fails: str = "") -> None:
        self.unflushed, self.busy, self.fails = unflushed, busy, fails
        self.results = [SimpleNamespace(status=result) for result in results]
        self.transaction_status = status
        self.sent: list[bytes] = []

    def _libpq(self, name: str) -> None:
        if name == self.fails:
            raise OperationalError(f"{name} failed: server closed the connection unexpectedly")

    def send_query(self, command: bytes) -> None:
        self._libpq("send_query")
        self.sent.append(command)

    def flush(self) -> int:
        self._libpq("flush")
        self.unflushed -= 1
        return int(self.unflushed >= 0)

    def consume_input(self) -> None:
        self._libpq("consume_input")

    def is_busy(self) -> bool:
        self.busy -= 1
        return self.busy >= 0

    def get_result(self) -> Any:
        return self.results.pop(0) if self.results else None


def test_the_proof_is_one_select_1_answered_within_its_deadline() -> None:
    now = [100.0]
    waits: list[tuple[int, bool, float]] = []

    def ready(fd: int, *, write: bool, seconds: float) -> bool:
        waits.append((fd, write, seconds))
        now[0] += 0.25
        return True

    pgconn = Pgconn(unflushed=1, busy=1)
    assert gcp_runner.answers_in_time(SimpleNamespace(pgconn=pgconn), clock=lambda: now[0],
                                      ready=ready)
    assert pgconn.sent == [b"select 1"]
    # Once for the socket to take the query, once for the answer: one deadline over both.
    assert waits == [(Pgconn.socket, True, 3.0), (Pgconn.socket, False, 2.75)]
    assert gcp_runner.CONTROL_CONNECTION_PROOF_SECONDS == 3.0


def test_a_proof_unanswered_by_its_deadline_fails_and_waits_no_longer() -> None:
    # A peer gone without a reset: psycopg's own waits would hold the statement until TCP gives up.
    now = [0.0]
    waits: list[float] = []

    def ready(fd: int, *, write: bool, seconds: float) -> bool:
        waits.append(seconds)
        now[0] += 2.0  # each wait wakes with the answer still incomplete
        return True

    assert not gcp_runner.answers_in_time(SimpleNamespace(pgconn=Pgconn(busy=10)),
                                          clock=lambda: now[0], ready=ready)
    assert waits == [3.0, 1.0]  # none once the deadline has passed
    timed_out: list[float] = []

    def nothing(fd: int, *, write: bool, seconds: float) -> bool:
        timed_out.append(seconds)
        return False

    assert not gcp_runner.answers_in_time(SimpleNamespace(pgconn=Pgconn()), clock=lambda: 0.0,
                                          ready=nothing)
    assert timed_out == [3.0]


@pytest.mark.parametrize("script", [
    {"fails": "send_query"}, {"fails": "flush"}, {"fails": "consume_input"},
    {"results": (pq.ExecStatus.FATAL_ERROR,)}, {"results": ()},
    {"results": (pq.ExecStatus.TUPLES_OK, pq.ExecStatus.TUPLES_OK)},
    {"status": pq.TransactionStatus.INERROR},
], ids=["send-refused", "flush-failed", "server-closed", "error-answer", "no-answer",
        "two-answers", "left-in-error"])
def test_a_proof_that_fails_or_has_no_clean_answer_finds_the_connection_dead(
        script: dict[str, Any]) -> None:
    assert not gcp_runner.answers_in_time(SimpleNamespace(pgconn=Pgconn(**script)),
                                          ready=lambda _fd, **_kwargs: True)


def test_a_wait_on_the_socket_is_for_its_own_event_and_never_with_no_time_left() -> None:
    left, right = socket.socketpair()
    with left, right:
        assert gcp_runner.socket_ready(left.fileno(), write=True, seconds=5.0)  # writable now
        assert not gcp_runner.socket_ready(left.fileno(), write=False, seconds=0.0)
        right.sendall(b"Z")
        assert gcp_runner.socket_ready(left.fileno(), write=False, seconds=5.0)  # readable now


class MetadataClock:
    def __init__(self) -> None:
        self.now = 0.0
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds

    def calls(self) -> gcp_io.MetadataCalls:
        return gcp_io.MetadataCalls(clock=self, sleep=self.sleep)


def test_the_watcher_answers_each_request_once_in_guest_attributes() -> None:
    requests = iter([
        (json.dumps({"id": "ping-abc123", "kind": "ping"}), "e1"),
        (json.dumps({"id": "ping-abc123", "kind": "ping"}), "e1"),  # the same request again
        (json.dumps({"id": "gate-def456", "kind": "gate", "payload": json.dumps(
            {"host": "10.20.0.5", "port": 6432, "dbname": "d", "project": PROJECT,
             "secret_id": MASTER, "username": "postgres"})}), "e2"),
    ])
    written: list[tuple[str, str]] = []

    def attribute(key: str, *, wait_for_change: bool, last_etag: str | None,
                  timeout_seconds: int) -> tuple[str | None, str | None]:
        return next(requests)

    def write(key: str, value: str) -> None:
        written.append((key, value))

    clock = MetadataClock()
    gcp_runner.watch(credential=object(), once=True, attribute=attribute, write=write,
                     clear=lambda: None, clock=clock, sleep=clock.sleep)
    keys = [key for key, _ in written]
    # Every key is one segment under the namespace: run 9 (2026-11-10) wrote `watcher/ready`,
    # which the metadata server refused with 400, and the watcher crash-looped on it.
    assert keys[:2] == ["watcher__ready", "watcher__gcp"]
    assert dict(written)["watcher__gcp"] == gcp_runner.gcp_runner_sha256()
    assert keys[2:] == ["ping-abc123__o__0", "ping-abc123__n", "ping-abc123__status"]
    assert dict(written)["ping-abc123__status"] == "done:0"
    assert gcp_io.decode_reply([dict(written)["ping-abc123__o__0"]]) == "pong"
    assert all(gcp_io.GUEST_KEY.fullmatch(key) for key in keys)
    for key in keys:
        gcp_io._guest_url(gcp_io.GUEST_NAMESPACE, key)  # each one would reach the server


class Opened:
    """urllib's opener for the metadata server: records each request, answers `body`."""

    def __init__(self, body: bytes = b"") -> None:
        self.requests: list[Any] = []
        self.body = body

    def __call__(self, request: Any, timeout: float) -> Any:
        self.requests.append(request)
        return BytesIO(self.body)


def test_a_guest_attribute_is_one_namespace_and_one_key_segment() -> None:
    root = f"{gcp_io.METADATA_ROOT}/instance/guest-attributes"
    opened = Opened()
    gcp_io.write_guest_attribute("watcher__ready", "boot-1:4242", opener=opened)
    gcp_io.delete_guest_attribute("ping-abc123__o__0", opener=opened)
    assert [(request.get_method(), request.full_url) for request in opened.requests] == [
        ("PUT", f"{root}/anti-demo/watcher__ready"),
        ("DELETE", f"{root}/anti-demo/ping-abc123__o__0")]
    assert opened.requests[0].data == b"boot-1:4242"
    # Run 9's key, and every other shape the metadata server refuses, never leaves the VM.
    for key in ("watcher/ready", "ping-abc123/o.0", "anti-demo/watcher/ready", "/"):
        with pytest.raises(ValueError, match="no slash"):
            gcp_io.write_guest_attribute(key, "v", opener=opened)
    for key in ("o.0", "", "a b", "café", "a%2Fb", "a" * 129):
        with pytest.raises(ValueError, match="not a guest-attribute key"):
            gcp_io.delete_guest_attribute(key, opener=opened)
    with pytest.raises(ValueError, match="namespace"):
        gcp_io.write_guest_attribute("watcher__ready", "v", namespace="anti-demo/watcher",
                                     opener=opened)
    with pytest.raises(ValueError, match="namespace"):
        gcp_io.guest_attribute_keys(namespace="", opener=opened)
    assert len(opened.requests) == 2
    listing = Opened(b"watcher__ready\nwatcher__gcp\n\n")
    assert gcp_io.guest_attribute_keys(opener=listing) == ["watcher__ready", "watcher__gcp"]
    assert listing.requests[0].full_url == f"{root}/anti-demo/"


def test_flat_keys_join_parts_that_cannot_hold_the_separator() -> None:
    assert gcp_io.flat_key("watcher", "ready") == gcp_io.WATCHER_READY_KEY == "watcher__ready"
    assert gcp_io.WATCHER_GCP_KEY == "watcher__gcp"
    assert gcp_io.flat_key("ping-abc123", "o", "3") == "ping-abc123__o__3"
    for parts in ((), ("watcher/ready",), ("o.3",), ("a_b",), ("",), ("ping", 3)):
        with pytest.raises(ValueError, match="key parts"):
            gcp_io.flat_key(*parts)  # type: ignore[arg-type]
    # Compute Engine's 128-byte key limit, at the edge.
    assert len(gcp_io.flat_key("a" * 120, "status")) == 128
    with pytest.raises(ValueError, match="128 bytes"):
        gcp_io.flat_key("a" * 121, "status")
    # A request ID (REQUEST_ID: lowercase letters, numerals and hyphens) is always one part, so
    # the separator can never appear inside one, and its longest reply key still fits.
    assert "_" not in gcp_runner.REQUEST_ID.pattern
    assert gcp_runner.REQUEST_ID.fullmatch("ping__abc123") is None
    last_chunk = str(gcp_io.REPLY_MAX_CHUNKS - 1)
    for request_id in ("abcd", "ping-abc123", "install-0a1b2c3d4e5f", "a" + "-9" * 31 + "z"):
        assert gcp_runner.REQUEST_ID.fullmatch(request_id)
        for field in (("status",), ("n",), ("err",), ("o", last_chunk)):
            key = gcp_io.flat_key(request_id, *field)
            assert key.split(gcp_io.GUEST_KEY_SEPARATOR) == [request_id, *field]


def test_a_reply_is_written_in_one_segment_keys_with_its_status_last() -> None:
    written: list[tuple[str, str]] = []

    def write(key: str, value: str) -> None:
        written.append((key, value))

    stdout = "".join(f"SETUP_RESULT:{index:05d}:{index * 7919 % 10007}\n" for index in range(600))
    gcp_io.publish_reply("harness-0a1b2c", 3, stdout, "x" * 300 + "tail", write=write,
                         metadata=MetadataClock().calls())
    values = dict(written)
    count = int(values["harness-0a1b2c__n"])
    assert 1 < count <= gcp_io.REPLY_MAX_CHUNKS
    assert [key for key, _ in written] == [
        *(f"harness-0a1b2c__o__{index}" for index in range(count)),
        "harness-0a1b2c__n", "harness-0a1b2c__err", "harness-0a1b2c__status"]
    assert values["harness-0a1b2c__status"] == "done:3"
    assert values["harness-0a1b2c__err"] == ("x" * 300 + "tail")[-200:]
    assert gcp_io.decode_reply(list(gcp_io.iter_chunks(values, "harness-0a1b2c"))) == stdout
    # An empty stderr is not written: the reader takes a missing `err` as empty.
    written.clear()
    gcp_io.publish_reply("ping-0a1b2c", 0, "pong", "", write=write)
    assert [key for key, _ in written] == ["ping-0a1b2c__o__0", "ping-0a1b2c__n",
                                           "ping-0a1b2c__status"]
    # Too large to send: refused whole, never cut.
    written.clear()
    noise = random.Random(5).randbytes(30_000).hex()
    gcp_io.publish_reply("harness-0a1b2c", 0, noise, "", write=write)
    assert [key for key, _ in written] == ["harness-0a1b2c__err", "harness-0a1b2c__n",
                                           "harness-0a1b2c__status"]
    assert dict(written)["harness-0a1b2c__status"] == "too_large"
    assert dict(written)["harness-0a1b2c__err"].startswith("reply too large")
    # A reply ID that cannot be a key part is refused before anything is written.
    written.clear()
    with pytest.raises(ValueError, match="key parts"):
        gcp_io.publish_reply("install/0a1b2c", 0, "x", "", write=write)
    assert written == []


def test_clearing_earlier_answers_keeps_the_watchers_attestation_alone() -> None:
    listed = ["watcher__ready", "watcher__gcp", "ping-0a1b2c__status", "ping-0a1b2c__o__0",
              "watcher__status", "not/one-segment"]
    deleted: list[str] = []
    gcp_runner.clear_replies(keys=lambda: listed, delete=deleted.append,
                             metadata=MetadataClock().calls())
    # A reply to a request named "watcher" is an answer like any other; a listed name that is not
    # one key segment was never written here and cannot be deleted by name.
    assert deleted == ["ping-0a1b2c__status", "ping-0a1b2c__o__0", "watcher__status"]


class Stopped(Exception):
    """The scripted metadata server has no answer left: the watch ends there."""


class RequestKey:
    """The metadata server's `anti-demo-request` as the watcher reads it: the scripted answers in
    turn, each read recorded as (waited for a change, the ETag it named)."""

    def __init__(self, *answers: tuple[str | None, str | None]) -> None:
        self.answers = list(answers)
        self.reads: list[tuple[bool, str | None]] = []

    def __call__(self, key: str, *, wait_for_change: bool, last_etag: str | None,
                 timeout_seconds: int) -> tuple[str | None, str | None]:
        assert key == gcp_io.REQUEST_KEY and timeout_seconds == gcp_runner.WATCH_TIMEOUT_SECONDS
        self.reads.append((wait_for_change, last_etag))
        if not self.answers:
            raise Stopped
        return self.answers.pop(0)


def ping(request_id: str) -> str:
    return json.dumps({"id": request_id, "kind": "ping"})


def watched(key: RequestKey, **kwargs: Any) -> tuple[list[str], list[float]]:
    """One watch, until the scripted metadata server runs dry: the request IDs it answered, in
    order, and the pauses it took."""

    written: list[tuple[str, str]] = []
    clock = MetadataClock()
    with pytest.raises(Stopped):
        gcp_runner.watch(credential=object(), attribute=key,
                         write=lambda name, value: written.append((name, value)),
                         clear=lambda: None, sleep=clock.sleep, clock=clock, **kwargs)
    return [name.removesuffix("__status") for name, _ in written
            if name.endswith("__status")], clock.slept


def test_a_request_already_in_metadata_is_answered_without_waiting() -> None:
    # Written before this watcher started: a plain read finds it and its ETag, it is answered at
    # once, and only then does the watcher wait for a change, naming that ETag.
    key = RequestKey((ping("ping-abc123"), "etag-1"))
    # Attestation and cleanup consume the first three guest calls; the three reply PUTs
    # wait for the next second. This is not a wait_for_change on an absent ETag.
    assert watched(key) == (["ping-abc123"], [1.0])
    assert key.reads == [(False, None), (True, "etag-1")]
    # Absent at start (a first install): read plainly again every 2 s, never a 60 s wait without
    # an ETag, so the first request is answered within one poll of being written.
    key = RequestKey((None, None), (None, None), (ping("ping-def456"), "etag-2"))
    assert watched(key) == (["ping-def456"], [gcp_runner.UNWATCHED_READ_SECONDS] * 2 + [1.0])
    assert key.reads == [(False, None), (False, None), (False, None), (True, "etag-2")]
    # A value that came back without an ETag is read again plainly, after the same pause.
    key = RequestKey((ping("ping-0a1b2c"), None), (ping("ping-0a1b2c"), "etag-3"))
    assert watched(key) == (["ping-0a1b2c"], [1.0, gcp_runner.UNWATCHED_READ_SECONDS])
    assert key.reads == [(False, None), (False, None), (True, "etag-3")]


def test_a_restarted_watcher_never_runs_the_request_it_already_took(watcher_state: Path) -> None:
    assert watched(RequestKey((ping("ping-abc123"), "etag-1")))[0] == ["ping-abc123"]
    assert watcher_state.read_text(encoding="utf-8") == "ping-abc123\n"
    # Restarted (a crash, a reset, a reinstall) with that request still in metadata: it is not run
    # again, the wait's timeout handing it back is not run either, and the next request is.
    key = RequestKey((ping("ping-abc123"), "etag-1"), (ping("ping-abc123"), "etag-1"),
                     (ping("ping-def456"), "etag-2"))
    assert watched(key)[0] == ["ping-def456"]
    assert key.reads == [(False, None), (True, "etag-1"), (True, "etag-1"), (True, "etag-2")]
    assert gcp_runner.last_request_id() == "ping-def456"


def test_a_request_the_watcher_died_under_is_not_run_again() -> None:
    harness = json.dumps({"id": "harness-abc123", "kind": "harness", "payload": "QUJD"})

    def reset_under_it(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("the VM was reset under the request")

    # Taken before it runs, as SSM runs a command once: the restarted watcher leaves it.
    with pytest.raises(RuntimeError, match="reset under"):
        gcp_runner.watch(credential=object(), attribute=RequestKey((harness, "etag-1")),
                         write=lambda name, value: None, clear=lambda: None,
                         run=reset_under_it, sleep=lambda _seconds: None)
    assert gcp_runner.last_request_id() == "harness-abc123"
    runs: list[Any] = []
    assert watched(RequestKey((harness, "etag-1")),
                   run=lambda *args, **kwargs: runs.append(args))[0] == []
    assert runs == []


def metadata_error(status: int, retry_after: str = "") -> urllib.error.HTTPError:
    headers = {"Retry-After": retry_after} if retry_after else {}
    return urllib.error.HTTPError("metadata", status, "failed", headers, None)  # type: ignore[arg-type]


def test_metadata_retry_after_uses_the_existing_backoff_budget() -> None:
    clock = MetadataClock()
    waits = iter(["17", "60"])

    def throttled() -> None:
        raise metadata_error(429, next(waits))

    with pytest.raises(urllib.error.HTTPError):
        clock.calls().send(throttled)
    assert clock.slept == [17]  # the second requested pause no longer fits


def test_a_throttled_reply_retries_only_the_failed_field_never_the_harness() -> None:
    clock = MetadataClock()
    request_id = "harness-abc123"
    request = json.dumps({"id": request_id, "kind": "harness", "payload": "QUJD"})
    reads: list[tuple[bool, str | None]] = []
    sent: list[float] = []
    puts: list[tuple[str, str]] = []
    clears: list[float] = []
    runs: list[str] = []

    def read(_key: str, **options: Any) -> tuple[str, str]:
        reads.append((options["wait_for_change"], options["last_etag"]))
        if len(reads) == 1:
            return "{}", "old"
        if len(reads) == 2:
            raise metadata_error(503)
        return request, "new"

    def clear() -> None:
        assert gcp_runner.last_request_id() is None
        sent.append(clock())
        clears.append(clock())
        if len(clears) == 1:
            raise TimeoutError

    def run(command: list[str], **_options: Any) -> Any:
        assert gcp_runner.last_request_id() == request_id
        runs.append(command[1])
        return SimpleNamespace(returncode=0, stdout="exact output", stderr="diagnostic")

    def write(key: str, value: str) -> None:
        sent.append(clock())
        puts.append((key, value))
        if puts.count((key, value)) == 1:
            raise metadata_error(429 if key.endswith(("__ready", "__n", "__status")) else 503)

    assert gcp_runner.watch(credential=object(), once=True, attribute=read, clear=clear,
                            write=write, run=run, sleep=clock.sleep, clock=clock) == 0
    assert reads == [(False, None), (True, "old"), (True, "old")]
    assert len(clears) == 2 and runs == ["QUJD"]
    assert puts[::2] == puts[1::2]  # same field and bytes, even for a lost status acknowledgement
    assert [key for key, _ in puts[::2]] == [
        "watcher__ready", "watcher__gcp", f"{request_id}__o__0", f"{request_id}__n",
        f"{request_id}__err", f"{request_id}__status"]
    assert gcp_io.decode_reply(list(gcp_io.iter_chunks(dict(puts), request_id))) == "exact output"
    assert puts[-1] == (f"{request_id}__status", "done:0")
    # Attempts, not just successful writes, count against both rolling windows.
    assert all(sent[i] - sent[i - 3] >= 1 for i in range(3, len(sent)))
    assert all(sent[i] - sent[i - 10] >= 60 for i in range(10, len(sent)))
    assert watched(RequestKey((request, "new")), run=run)[0] == [] and runs == ["QUJD"]


def test_cleanup_retries_the_individual_list_and_delete_and_bounds_legacy_debt() -> None:
    old = [f"old-id__o__{n}" for n in range(96)]
    calls: list[str] = []

    def keys() -> list[str]:
        calls.append("list")
        if len(calls) == 1:
            raise metadata_error(503)
        return [*gcp_io.WATCHER_KEYS, *old]

    def delete(key: str) -> None:
        calls.append(key)
        if key == old[1] and calls.count(key) == 1:
            raise ConnectionResetError

    gcp_runner.clear_replies(keys=keys, delete=delete, metadata=MetadataClock().calls())
    assert calls == ["list", "list", old[0], old[1], *old[1:gcp_io.REPLY_MAX_CHUNKS + 3]]


@pytest.mark.parametrize("status", [403, 429, 503])
def test_a_permanent_or_exhausted_chunk_failure_never_commits_a_partial_reply(status: int) -> None:
    clock = MetadataClock()
    request = json.dumps({"id": "harness-abc123", "kind": "harness", "payload": "QUJD"})
    puts: list[str] = []
    runs: list[str] = []

    def run(command: list[str], **_options: Any) -> Any:
        runs.append(command[1])
        return SimpleNamespace(returncode=0, stdout="one answer", stderr="")

    def write(key: str, _value: str) -> None:
        puts.append(key)
        if key.endswith("__o__0"):
            raise metadata_error(status)

    with pytest.raises(urllib.error.HTTPError) as failure:
        gcp_runner.watch(credential=object(), once=True, attribute=RequestKey((request, "e")),
                         clear=lambda: None, write=write, run=run, sleep=clock.sleep, clock=clock)
    assert failure.value.code == status
    attempts = 1 if status == 403 else 1 + len(gcp_io.METADATA_RETRY_SECONDS)
    assert puts[2:] == ["harness-abc123__o__0"] * attempts
    assert clock() == 1 + (0 if status == 403 else sum(gcp_io.METADATA_RETRY_SECONDS))
    assert watched(RequestKey((request, "e")), run=run)[0] == [] and runs == ["QUJD"]


def test_a_failed_clear_does_not_consume_an_id_and_a_failed_marker_never_runs_it(
        tmp_path: Path) -> None:
    request = json.dumps({"id": "harness-abc123", "kind": "harness", "payload": "QUJD"})
    runs: list[str] = []

    def run(command: list[str], **_options: Any) -> Any:
        runs.append(command[1])
        return SimpleNamespace(returncode=0, stdout="one answer", stderr="")

    def refused() -> None:
        raise metadata_error(400)

    with pytest.raises(urllib.error.HTTPError):
        gcp_runner.watch(credential=object(), attribute=RequestKey((request, "e")),
                         clear=refused, write=lambda *_: None, run=run)
    assert gcp_runner.last_request_id() is None and runs == []
    with pytest.raises(FileNotFoundError):
        watched(RequestKey((request, "e")), run=run, last_request=tmp_path / "missing" / "id")
    assert runs == []
    assert watched(RequestKey((request, "e")), run=run)[0] == ["harness-abc123"]
    assert runs == ["QUJD"]


def test_the_last_request_is_kept_whole_read_back_or_ignored(tmp_path: Path) -> None:
    path = tmp_path / "state" / "last-request-id"
    path.parent.mkdir()
    assert gcp_runner.last_request_id(path) is None  # none taken yet
    path.write_text("not a request ID!\n", encoding="utf-8")
    assert gcp_runner.last_request_id(path) is None
    gcp_runner.remember_request_id("ping-abc123", path)
    assert gcp_runner.last_request_id(path) == "ping-abc123"
    assert path.stat().st_mode & 0o777 == 0o600
    assert [entry.name for entry in path.parent.iterdir()] == ["last-request-id"]
    # A file that cannot be written is journaled, and the watcher cannot run the command.
    lines: list[str] = []
    with pytest.raises(FileNotFoundError):
        gcp_runner.remember_request_id("ping-def456", tmp_path / "gone" / "last-request-id",
                                       report=lines.append)
    assert lines == ["WATCHER_LAST_REQUEST_UNSAVED:FileNotFoundError"]
    # On a VM it sits under the install root, beside the runner's files, and in no digest.
    assert INSTALLED_LAST_REQUEST_PATH == RUNNER / "last-request-id"
    assert INSTALLED_LAST_REQUEST_PATH.name not in gcp_runner.GCP_RUNNER_ASSETS


def test_the_gate_commits_through_the_pool_or_reports_the_refusal() -> None:
    spec = {"host": "10.20.0.5", "port": 6432, "dbname": "d", "project": PROJECT,
            "secret_id": MASTER, "username": "postgres"}

    class Connection:
        def __init__(self) -> None:
            self.closed = False

        def transaction(self) -> Any:
            class Transaction:
                def __enter__(self_inner) -> None:
                    return None

                def __exit__(self_inner, *args: Any) -> None:
                    return None

            return Transaction()

        def execute(self, statement: str) -> None:
            return None

        def close(self) -> None:
            self.closed = True

    seen: list[dict[str, Any]] = []

    def connect(**kwargs: Any) -> Connection:
        seen.append(kwargs)
        return Connection()

    answer = gcp_runner.gate(spec, object(), read=lambda p, n, c: "pw", connect=connect)
    assert answer == {"committed": True, "refused": False, "error": ""}
    assert seen[0]["user"] == "postgres" and seen[0]["password"] == "pw"
    assert seen[0]["sslmode"] == "require" and seen[0]["port"] == 6432

    class OperationalError(Exception):
        pass

    def refuse(**kwargs: Any) -> Connection:
        raise OperationalError("connection refused")

    assert gcp_runner.gate(spec, object(), read=lambda p, n, c: "pw", connect=refuse) == {
        "committed": False, "refused": True, "error": "OperationalError"}
    assert gcp_runner.gate(spec, object(), read=lambda p, n, c: None, connect=connect)["error"] == (
        "secret_unavailable")


def test_handle_request_runs_the_three_kinds_and_refuses_the_rest() -> None:
    assert gcp_runner.handle_request({"kind": "ping"}, object()) == (0, "pong", "")
    status, _, stderr = gcp_runner.handle_request({"kind": "harness", "payload": "not base64!"},
                                                  object())
    assert (status, stderr) == (65, "RUNNER_ERROR:request_invalid")
    status, _, stderr = gcp_runner.handle_request({"kind": "ssh"}, object())
    assert status == 65 and stderr.startswith("RUNNER_ERROR:request_kind_unknown")

    def run(args: list[str], **kwargs: Any) -> Any:
        assert args[0].endswith("run_connection_spike_gcp.sh") and args[1] == "QUJD"
        return SimpleNamespace(returncode=0, stdout="SETUP_SETTLED:n\n", stderr="")

    assert gcp_runner.handle_request({"kind": "harness", "payload": "QUJD"}, object(), run=run) == (
        0, "SETUP_SETTLED:n\n", "")


def test_the_gcp_files_are_outside_the_digest_aws_seals() -> None:
    import connection_spike_runner

    assert connection_spike_runner.RUNNER_HARNESS_ASSETS == (
        "connection_spike_runner.py", "round5_fanin.py", "external_io.py",
        "run_connection_spike.sh", "requirements-round5.txt")
    assert set(gcp_runner.GCP_RUNNER_ASSETS).isdisjoint(
        connection_spike_runner.RUNNER_HARNESS_ASSETS)
    assert gcp_runner.gcp_runner_sha256() == gcp_runner.gcp_runner_sha256(RUNNER)


#: The harness's own files, by their SHA-256. AWS seals these, and the Google edition changes them
#: by not one byte: its shims change the harness in their own process (Ryan, 2026-10-20: "leave AWS
#: untouched"). When AWS changes its harness, this is where the Google shims are read against it
#: again, and these move with it.
#:
#: Four are main's (b81b18a, the commit after v1.3.1 that lets Round 5 wait up to 25 minutes for a
#: slow Proxy hostname). `connection_spike_runner.py` moved for every edition after the bout of
#: 2026-12-04 rung 150 s after its arm: a Lakebase lane released 30 s or more after its workers
#: reported ready first makes sure Lakebase answers one query on a new observer connection, after
#: T0 and before its clients go (`_wake_lane_database`). Read against these shims then: none wraps
#: or replaces the parent's release or that step, its connection is the observer's own, which
#: `require_tls_for` leaves at verify-full for Lakebase's host, and the retried login codes are
#: untouched. Here a shim of this edition's own switches the step off
#: (`switch_off_the_lakebase_wake`), because the App holds the endpoint awake from the arm.
SEALED_HARNESS_SHA256 = {
    "connection_spike_runner.py":
        "93c1934739eecb018fb6d3bc1e7ba7b512c80b76abb5210fb09aa7183a1a960c",
    "round5_fanin.py":
        "357c4993012d442c22e47071c309229904480eab9f231fbda4ea7c2bb4d6606c",
    "external_io.py":
        "df663e7c9efd8c54cd66fbacbdaa3dcd22aeb3675c039e8be0e3569d4b4a87c9",
    "run_connection_spike.sh":
        "61915ea01c78d0d0c28a853c397ba7c69d0ca7b1bf10672b23b15d29e4ffa975",
    "requirements-round5.txt":
        "7c864241ca65c457fd8b5477c59e4f6a5ee673ca370ef01dec6e0520fa8f8984",
}


def file_sha256s(root: Path, names: Iterable[str]) -> dict[str, str]:
    return {name: hashlib.sha256((root / name).read_bytes()).hexdigest() for name in names}


def test_the_harness_files_are_mains_byte_for_byte(tmp_path: Path) -> None:
    # The five files AWS seals are every file under runner/ that is neither Google's nor Azure's,
    # and each is main's to the byte, whatever the shims retry (FINDINGS 79 and 96). A copy one
    # byte off reads otherwise.
    import connection_spike_runner

    assert tuple(SEALED_HARNESS_SHA256) == connection_spike_runner.RUNNER_HARNESS_ASSETS
    assert {item.name for item in RUNNER.iterdir()
            if item.suffix in {".py", ".sh", ".txt"}
            and "gcp" not in item.name and "azure" not in item.name} == set(SEALED_HARNESS_SHA256)
    assert file_sha256s(RUNNER, SEALED_HARNESS_SHA256) == SEALED_HARNESS_SHA256
    for name in SEALED_HARNESS_SHA256:
        (tmp_path / name).write_bytes((RUNNER / name).read_bytes())
    with (tmp_path / "round5_fanin.py").open("ab") as copy:
        copy.write(b"\n")
    assert file_sha256s(tmp_path, SEALED_HARNESS_SHA256) != SEALED_HARNESS_SHA256


def test_the_entry_point_refuses_to_run_without_the_project_or_the_pooled_port(
        monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "argv", ["gcp_runner.py", "QUJD"])
    monkeypatch.delenv(gcp_runner.PROJECT_ENVIRONMENT, raising=False)
    assert gcp_runner.main() == 2
    monkeypatch.setenv(gcp_runner.PROJECT_ENVIRONMENT, PROJECT)
    monkeypatch.delenv(gcp_runner.POOLED_PORT_ENVIRONMENT, raising=False)
    assert gcp_runner.main() == 2
