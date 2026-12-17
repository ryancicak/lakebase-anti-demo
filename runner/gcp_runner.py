"""Round 5's runner on Google Cloud: the AWS harness, byte for byte, on Pub/Sub and Secret Manager.

The harness (`connection_spike_runner.py` and the files `RUNNER_HARNESS_ASSETS` names) reaches AWS
through boto3 alone, and only for two things: its control queue (SQS ``ReceiveMessage`` and
``DeleteMessage``) and its secrets (Secrets Manager ``GetSecretValue``). This entry point registers
a stand-in ``boto3`` (and the ``botocore.config`` it is handed) before the harness is imported, so
the same calls land on the lane's Pub/Sub pull subscription and the installation's Secret Manager
secrets, as the VM's attached service account (`gcp_io`). Nothing else of boto3 exists here: a call
the stand-in doesn't know fails at once rather than reaching for AWS.

The harness files are left exactly as AWS seals them (Ryan, 2026-10-20: "leave AWS untouched"), so
no AWS installation's sealed digest moves. Riding its contract unchanged:

- **A secret is named by an ARN-shaped identifier**, as the harness checks:
  ``arn:aws:secretsmanager:<region>:000000000000:secret:<name>``. The name is the Secret Manager
  secret's ID; the region and account are placeholders that only have to agree across one request.
- **The queue is named by its address**, ``pubsub://<project>/<subscription>``, in the argument the
  harness passes to ``ReceiveMessage`` as ``QueueUrl``.

    python3 gcp_runner.py <the harness's own arguments>

with ``ANTI_DEMO_GCP_PROJECT`` set to the installation's project, ``ANTI_DEMO_POOLED_PORT`` to the
competitor's pooled port, and ``ANTI_DEMO_REQUIRE_TLS_HOSTS`` to the competitor's addresses.

The harness runs its fan-in workers as fresh interpreters (multiprocessing's "spawn"). Each one runs
this file again, as ``__mp_main__``, before it imports the harness, and installs the same stand-ins
and shims then, from the same environment.

A resident agent attests what it loaded twice: the harness writes its own attestation, and this
writes one beside it with the digest of the Google files (`GCP_RUNNER_ASSETS`), so the installer
proves both halves of the running process, as SSM's install proves the harness on AWS.

**The pooled port** (as the Azure shim): AWS's pooled path is a host of its own on 5432 (the bout's
Proxy endpoint); AlloyDB's is the instance's own private address on 6432 (its managed pool). The
harness takes a bout's client port from the lane's sealed credential, so on its own it would send
the 10,000 clients to the instance's direct port. `point_bouts_at_the_pooler` gives the competitor
lane's bout clients the pooled port, and only them.

**The TLS mode** (GCP design decision 3, FINDINGS 10, 13 and 63). The harness connects verify-full
against the trust bundle, and its fan-in refuses a client that is not. AlloyDB's direct and pooled
ports present a certificate no root can verify and no host name matches (``CN=unused``,
``DNS:localhost``): Google documents ``sslmode=require`` as the only direct mode. So, for the
competitor's addresses alone, `require_tls_for` gives the connections libpq's ``sslmode=require``:

- the fan-in's clients upgrade with `start_tls_unverified`: the channel is encrypted, and no server
  is authenticated;
- under it, a client answers the server's login challenge, as libpq does under
  ``sslmode=require``. The harness answers one (a cleartext password, or SCRAM) only over a
  verified channel, so without this no client of these addresses could log in at all, and
  AlloyDB's managed pool asks for the password in cleartext inside TLS (bout 7, 2026-11-11). The
  client's record stays as it was: ``tls_verified`` False, ``tls_mode`` "require", and
  ``auth_method`` whichever the server asked for;
- the psycopg connects take ``sslmode=require`` with no root.

The Lakebase lane keeps verify-full against the public roots, and every other client keeps the
harness's rule. The card and the receipt disclose the mode. The harness files stay as sealed; the
change is made in this process and attested by the digest of these files.

**The control plane's connections** (FINDINGS 65, 2026-11-11). On Google Cloud, opening a new
connection to a Lakebase endpoint stalls now and then for seconds while an established one stays
fast, and the harness opens one for every control-plane call, a heartbeat every 2 s: the runners
journaled writes of 2 to 11 s, once 30 s, about 150 times in a few hours, and a late heartbeat
made the App's provenance check miss (the idle Round 5 card's flicker; after the 30 s one, a
rewarm). So
`keep_control_plane_connections` keeps each thread's control-plane connection open between those
calls, proved with one round trip before it is lent again, and replaced when it is dead, aged or
rotated.

What this process wraps, the harness's files staying as sealed:

- the competitor's bout clients' port and TLS mode (`point_bouts_at_the_pooler`,
  `require_tls_for`);
- as the Azure runner does, a held client's end journaled (`journal_held_client_losses`), each
  control-plane call timed (`time_the_control_plane`) and its connect tried again
  (`retry_control_plane_connects`);
- Google's alone, each thread's control-plane connection kept between calls
  (`keep_control_plane_connections`);
- Google's alone too, a login the server answers with an internal error (SQLSTATE XX000) retried
  in its slot like a refused one, on both lanes, inside the harness's own budgets
  (`retry_internal_error_logins`), and each such login journaled in the server's own words
  (`journal_internal_error_logins`);
- and a login that times out, still unfinished at the harness's 20 s, retried the same way on a new
  connection (`retry_timed_out_logins`), and each such login journaled
  (`journal_timed_out_logins`);
- Google's alone as well, the harness's wait for Lakebase to answer before a lane released long
  after its arm lets its clients go switched off, because here the App holds the endpoint awake from
  the arm (`switch_off_the_lakebase_wake`).

**The watcher** (``--watch``, Phase 0 FINDINGS 17): the App has no SSM or Run Command on Google, so
each VM runs a resident watcher that reads a request from instance metadata (``anti-demo-request``,
through the metadata server's ``wait_for_change``), runs it, and writes the answer into guest
attributes (``anti-demo/<id>__status`` and the rest, every key one segment: `gcp_io.flat_key`),
which the App reads through the Compute API. It takes each request at most once, across restarts
too (`LAST_REQUEST_PATH`), and reads plainly whenever it has no ETag to wait on, so a request
already in metadata is answered at once. Three kinds: a harness request
(`run_connection_spike_gcp.sh '<encoded>'`, as SSM sends it), the pooled-path gate (one exact
transaction through the pool, which answers on the private address only), and a ping.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import hashlib
import json
import math
import os
import re
import resource
import secrets
import select
import ssl
import struct
import subprocess
import sys
import threading
import time
import types
import urllib.error
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

# run_connection_spike_gcp.sh runs this with -I, which keeps the script's own directory off
# sys.path. gcp_io and the harness are installed beside it, and the harness resolves its own
# siblings the same way.
_RUNNER_DIRECTORY = str(Path(__file__).resolve().parent)
if _RUNNER_DIRECTORY not in sys.path:
    sys.path.insert(0, _RUNNER_DIRECTORY)

from gcp_io import (  # noqa: E402
    GATE_REPLY_KEY,
    GUEST_KEY,
    REPLY_MAX_CHUNKS,
    REQUEST_KEY,
    SLOW_CALL_SECONDS,
    WATCHER_GCP_KEY,
    WATCHER_KEYS,
    WATCHER_READY_KEY,
    ControlMessage,
    MetadataCalls,
    MetadataCredential,
    delete_guest_attribute,
    guest_attribute_keys,
    instance_attribute,
    publish_reply,
    pumped_control_queue,
    report_slow,
    secret_manager_secret,
    write_guest_attribute,
)

#: The identifier the harness's secret checks accept, carrying a Secret Manager secret's ID.
SECRET_ID = re.compile(
    r"^arn:aws:secretsmanager:(?P<region>[a-z0-9-]+):000000000000:secret:"
    r"(?P<name>[A-Za-z_][A-Za-z0-9_-]{0,254})$"
)
QUEUE_ADDRESS = re.compile(
    r"^pubsub://(?P<project>[a-z][a-z0-9-]{4,28}[a-z0-9])/"
    r"(?P<subscription>[A-Za-z][A-Za-z0-9._~+%-]{2,254})$"
)
PROJECT_ID = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
REQUEST_ID = re.compile(r"^[a-z0-9][a-z0-9-]{3,63}$")
#: The AWS edition's control queues' visibility timeout, which the agent also asks for.
VISIBILITY_TIMEOUT_SECONDS = 720
#: The Google half of the runner, digested as the harness digests its own files.
GCP_RUNNER_ASSETS = (
    "gcp_runner.py",
    "gcp_io.py",
    "run_connection_spike_gcp.sh",
    "requirements-round5-gcp.txt",
)
ATTESTATION_DIRECTORY = Path("/run")
_LANE_ID = re.compile(r"^[a-z][a-z0-9_-]{0,31}$")
#: The open-file limit this raises its process to before the harness loads (the Azure runner's
#: reason: Ubuntu gives a service 1,024, a lane holds 10,000 sockets).
OPEN_FILES = 65_535
POOLED_PORT_ENVIRONMENT = "ANTI_DEMO_POOLED_PORT"
PROJECT_ENVIRONMENT = "ANTI_DEMO_GCP_PROJECT"
#: The hosts whose connections take `sslmode=require`: the r5 instance's private address, from the
#: unit file the installer writes. Everything else keeps verify-full against the trust bundle.
REQUIRE_TLS_HOSTS_ENVIRONMENT = "ANTI_DEMO_REQUIRE_TLS_HOSTS"
#: The credential the harness keeps for the competitor lane. It knows two, "rds" and "aurora",
#: and AlloyDB rides as "rds", as Azure's Flexible Server does.
POOLED_CREDENTIAL_IDS = frozenset({"rds"})
#: The Secret Manager secret holding the r5 cluster's admin password, and that login. Terraform
#: writes the password as a bare string (its write-only variable); the harness and the gate read
#: the competitor's master credential as JSON ``{"username", "password"}``, so the stand-in hands
#: that one secret over wrapped, and nothing else is reshaped (a control DSN is read as written).
MASTER_SECRET_ENVIRONMENT = "ANTI_DEMO_MASTER_SECRET"
MASTER_LOGIN_ENVIRONMENT = "ANTI_DEMO_MASTER_LOGIN"
RUN_SCRIPT = Path(_RUNNER_DIRECTORY) / "run_connection_spike_gcp.sh"
#: How long one harness request may run under the watcher: SSM's 120 s execution bound, with the
#: room the setup requests (a role made over a private address) have needed.
REQUEST_BOUND_SECONDS = 300.0
#: How long the watcher's wait on the metadata server lasts before it asks again.
WATCH_TIMEOUT_SECONDS = 60
#: How soon the watcher reads again when it has no ETag to wait on (the request key is absent, or
#: came back without one): a plain read, never a wait, which would hold a new request 60 s.
UNWATCHED_READ_SECONDS = 2.0
#: The last request this VM's watcher took, under the install root, kept across restarts (a crash,
#: a reset, a reinstall): a restarted watcher never runs the request still in metadata again.
LAST_REQUEST_PATH = Path(_RUNNER_DIRECTORY) / "last-request-id"
GATE_CONNECT_TIMEOUT_SECONDS = 10


# --- The pooled port and the TLS mode: the two shims -------------------------------------------


def point_bouts_at_the_pooler(harness: Any, pooled_port: int) -> None:
    """Give the competitor lane's bout clients `pooled_port`; refuse the bounded path."""

    if isinstance(pooled_port, bool) or not 1 <= pooled_port <= 65535:
        raise ValueError("not a port")
    load = harness._load_baseline_database

    def load_pooled(target: Any) -> dict[str, object]:
        value = load(target)
        if (target.baseline_credential_id or target.lane_id) in POOLED_CREDENTIAL_IDS:
            return {**value, "port": pooled_port}
        return value

    async def bounded_refused(_client: Any, _target: Any) -> Any:
        raise harness.RunnerContractError("bounded_path_unavailable_on_gcp")

    harness._load_baseline_database = load_pooled
    harness._database_config = bounded_refused


def unverified_client_context() -> ssl.SSLContext:
    """libpq's ``sslmode=require`` in Python's ssl: TLS that encrypts, and authenticates nothing."""

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.options |= ssl.OP_NO_COMPRESSION
    return context


def require_tls_hosts(value: str | None = None) -> frozenset[str]:
    raw = os.environ.get(REQUIRE_TLS_HOSTS_ENVIRONMENT, "") if value is None else value
    return frozenset(item.strip() for item in raw.split(",") if item.strip())


async def start_tls_unverified(client: Any, fanin: Any, context: ssl.SSLContext) -> None:
    """The fan-in's TLS upgrade, step for step, for a client of the competitor's addresses.

    The harness's own `_start_tls` refuses any client whose context is not verify-full. This one
    upgrades with `unverified_client_context`: the channel is encrypted, and no server is
    authenticated. It records what it did, for the client's life: ``tls_verified`` stays False
    and ``tls_mode`` reads "require". Under that mode the client answers the server's login
    challenge (`require_tls_for`), and AlloyDB's managed pool asks for the password inside TLS.
    The installation's card and receipt disclose the mode; the digest of this file is in every
    receipt.
    """

    assert client.transport is not None
    loop = asyncio.get_running_loop()
    handshake_started_ns = time.perf_counter_ns()
    try:
        upgraded = await loop.start_tls(
            client.transport, client, context, server_side=False,
            server_hostname=str(client.database["host"]),
            ssl_handshake_timeout=fanin.CONNECT_TIMEOUT_SECONDS)
        if upgraded is None:
            raise fanin.FanInProtocolError("tls_upgrade_failed")
        fanin._record_phase("ssl_handshake_wall", handshake_started_ns)
        client.transport = upgraded
        client.awaiting_ssl = False
        client.upgrading_tls = False
        client.transport.resume_reading()
        ssl_object = client.transport.get_extra_info("ssl_object")
        if ssl_object is None:
            raise fanin.FanInProtocolError("tls_object_missing")
        client.tls_version = str(ssl_object.version() or "")
        cipher = ssl_object.cipher()
        client.cipher = str(cipher[0] if cipher else "")
        client.tls_verified = False
        client.tls_mode = "require"
        if not client.tls_version or not client.cipher:
            raise fanin.FanInProtocolError("tls_upgrade_failed")
        startup = b"".join((
            struct.pack("!I", 196608),
            fanin._cstring("user"), fanin._cstring(str(client.database["user"])),
            fanin._cstring("database"), fanin._cstring(str(client.database["dbname"])),
            fanin._cstring("application_name"), fanin._cstring(client.application_name),
            fanin._cstring("client_encoding"), fanin._cstring("UTF8"),
            b"\0",
        ))
        client.transport.write(struct.pack("!I", len(startup) + 4) + startup)
        if client.buffer:
            pending = bytes(client.buffer)
            client.buffer.clear()
            client.data_received(pending)
    except BaseException as exc:
        client._fail(exc)


def _upgraded_under_require(client: Any, required: frozenset[str]) -> bool:
    """Whether `client` is a client of a `required` host on the channel `start_tls_unverified`
    made: its mode "require", a TLS version and a cipher negotiated. Never a plaintext socket."""

    return (str(client.database.get("host")) in required
            and getattr(client, "tls_mode", "") == "require"
            and bool(client.tls_version) and bool(client.cipher))


def require_tls_for(harness: Any, fanin: Any, hosts: Iterable[str], *,
                    report: Callable[[str], None] = report_slow) -> ssl.SSLContext | None:
    """Connections to `hosts` take `sslmode=require`: the fan-in's clients through
    `start_tls_unverified`, the psycopg connects through libpq's own mode.

    Under `require` a client of `hosts` answers the server's login challenge, as libpq does: the
    harness's own exchange runs, a cleartext password or SCRAM-SHA-256, and the client's record
    keeps ``tls_verified`` False and ``tls_mode`` "require" (FINDINGS 63). Everything else is as
    the harness has it: a client of any other host, or one whose channel is not the TLS
    `start_tls_unverified` made, meets the harness's own refusal. Returns the context, or None
    when there is no such host."""

    required = frozenset(hosts)
    if not required:
        return None
    context = unverified_client_context()
    client = fanin.PostgresClient
    original_start_tls = client._start_tls
    original_authentication = client._authentication_inner

    @functools.wraps(original_start_tls)
    async def start_tls(self: Any) -> None:
        if str(self.database.get("host")) in required:
            await start_tls_unverified(self, fanin, context)
        else:
            await original_start_tls(self)

    @functools.wraps(original_authentication)
    def authentication_inner(self: Any, body: bytes) -> None:
        if _upgraded_under_require(self, required):
            # The harness answers a login challenge (a cleartext password, or SCRAM's first
            # message) only while `tls_verified` is true. That is verify-full's rule: hand nothing
            # to a server the channel has not authenticated. This installation's mode for these
            # addresses is `require` instead (AlloyDB's ports present a certificate no root
            # verifies), disclosed on the card and in the receipt, and under `require` a client
            # answers the server's challenge, as libpq does. So the flag reads true for this one
            # call, where the harness's check reads it, and the harness's own exchange runs
            # unchanged. The `finally` puts it back before anything else can read it: the call is
            # synchronous on the client's event loop, and after the upgrade the harness reads the
            # flag nowhere else. The client's record stays unverified.
            self.tls_verified = True
            try:
                original_authentication(self, body)
            finally:
                self.tls_verified = False
        else:
            original_authentication(self, body)

    client._start_tls = start_tls
    client._authentication_inner = authentication_inner

    def requiring(connect: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(connect)
        async def connect_requiring(descriptor: Any, **kwargs: Any) -> Any:
            if str(descriptor.get("host")) in required:
                kwargs.update(tls_mode="require", trust_bundle_path=None)
            return await connect(descriptor, **kwargs)

        return connect_requiring

    for module in (harness, fanin):
        if module is not None and hasattr(module, "connect_runner_database"):
            module.connect_runner_database = requiring(module.connect_runner_database)
    report(f"TLS_REQUIRE_SHIM:{','.join(sorted(required))}")
    return context


# --- The wraps the Azure runner also makes, each in this process ---------------------------------


def journal_held_client_losses(fanin: Any, *,
                               report: Callable[[str], None] = report_slow) -> None:
    """Journal how a held client's connection ended, which the harness counts and lets go."""

    client = fanin.PostgresClient
    original = client.connection_lost

    @functools.wraps(original)
    def connection_lost(self: Any, exc: BaseException | None) -> None:
        if not self.intentional_close and self.ready:
            reason = "EOF" if exc is None else type(exc).__name__
            report(f"FANIN_HELD_CLIENT_LOST:{self.lane_id}:{reason}:{str(exc or '')[:160]}")
        original(self, exc)

    client.connection_lost = connection_lost


CONTROL_PLANE_CALLS = ("_write_resident_event", "_last_resident_event_sequence",
                       "_resident_event_disposition")


def time_the_control_plane(harness: Any, *, clock: Callable[[], float] = time.monotonic,
                           report: Callable[[str], None] = report_slow) -> None:
    """Journal any of the harness's control-plane database calls that takes `SLOW_CALL_SECONDS`."""

    for name in CONTROL_PLANE_CALLS:
        call = getattr(harness, name)

        @functools.wraps(call)
        def timed(*args: Any, _call: Callable[..., Any] = call, _name: str = name,
                  **kwargs: Any) -> Any:
            started = clock()
            try:
                return _call(*args, **kwargs)
            finally:
                seconds = clock() - started
                if seconds >= SLOW_CALL_SECONDS:
                    report(f"CONTROL_DB_SLOW:{_name}:{seconds:.3f}")

        setattr(harness, name, timed)


CONTROL_CONNECT_ATTEMPTS = 3
CONTROL_CONNECT_RETRY_SECONDS = 0.5


class _RetryingPsycopg(types.ModuleType):
    """The harness's `psycopg`, with a `connect` that tries again and, inside a control-plane
    call, lends the thread's kept connection (`keep_control_plane_connections`); the rest is
    psycopg's own."""

    def __init__(self, real: Any, connect: Callable[..., Any]) -> None:
        super().__init__(real.__name__)
        self._real = real
        self.connect = connect

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)


def retry_control_plane_connects(harness: Any, *, attempts: int = CONTROL_CONNECT_ATTEMPTS,
                                 pause: float = CONTROL_CONNECT_RETRY_SECONDS,
                                 sleep: Callable[[float], None] = time.sleep,
                                 report: Callable[[str], None] = report_slow) -> None:
    """Try the harness's psycopg connects again when they fail, and only its connects."""

    real = harness.psycopg

    def connect(*args: Any, **kwargs: Any) -> Any:
        for attempt in range(1, attempts):
            try:
                return real.connect(*args, **kwargs)
            except real.OperationalError as error:
                report(f"CONTROL_DB_CONNECT_RETRY:{attempt}:{str(error)[:160]}")
                sleep(pause * attempt)
        return real.connect(*args, **kwargs)

    harness.psycopg = _RetryingPsycopg(real, connect)


# --- Each thread's control-plane connection, kept between the harness's calls (Google's alone) ---

#: How long a kept control-plane connection may serve before it is replaced: Cloud NAT's default
#: idle timeout for an established TCP connection (network.tf keeps the default), so none is
#: handed out after its NAT mapping could have lapsed through idleness alone.
CONTROL_CONNECTION_MAX_AGE_SECONDS = 20 * 60.0
#: How long a kept connection's proof (one ``select 1``) may take before it is taken for dead. In
#: FINDINGS 65's probe no query on a held connection took a second.
CONTROL_CONNECTION_PROOF_SECONDS = 3.0


def socket_ready(fd: int, *, write: bool, seconds: float) -> bool:
    """Whether `fd` can be written (or read) within `seconds`; False at once when none is left."""

    if seconds <= 0:
        return False
    poller = select.poll()
    poller.register(fd, select.POLLOUT if write else select.POLLIN)
    return bool(poller.poll(max(1, int(seconds * 1000))))


def answers_in_time(connection: Any, seconds: float = CONTROL_CONNECTION_PROOF_SECONDS, *,
                    clock: Callable[[], float] = time.monotonic,
                    ready: Callable[..., bool] = socket_ready) -> bool:
    """Whether `connection` answers one ``select 1`` within `seconds`.

    psycopg 3.3 bounds a connect (``connect_timeout``) but no statement: its waits wake only to
    look for an interrupt. A kept connection whose peer went away without a reset (a lapsed NAT
    mapping, a gateway gone) would hold the harness's next statement until TCP gives up, about
    fifteen minutes, and the harness tries no statement again. So the proof drives libpq's
    non-blocking calls itself (`psycopg.pq`, as psycopg's own generators do), every wait under
    one deadline. Any failure, any answer but one row set, or a connection left other than idle
    after it, is a dead connection.
    """

    from psycopg import pq

    deadline = clock() + seconds
    pgconn = connection.pgconn

    def waited(write: bool) -> bool:
        remaining = deadline - clock()
        return remaining > 0 and ready(pgconn.socket, write=write, seconds=remaining)

    try:
        pgconn.send_query(b"select 1")
        while pgconn.flush():
            if not waited(True):
                return False
        pgconn.consume_input()
        while pgconn.is_busy():
            if not waited(False):
                return False
            pgconn.consume_input()
        statuses = []
        while (result := pgconn.get_result()) is not None:
            statuses.append(result.status)
    except Exception:  # noqa: BLE001 - a round trip that failed in any way proves nothing
        return False
    return (statuses == [pq.ExecStatus.TUPLES_OK]
            and pgconn.transaction_status == pq.TransactionStatus.IDLE)


def _idle(connection: Any) -> bool:
    """Whether `connection` is open, unbroken and in no transaction: one that may be kept."""

    from psycopg import pq

    return (not connection.closed and not connection.broken
            and connection.info.transaction_status == pq.TransactionStatus.IDLE)


def _close_quietly(connection: Any) -> None:
    """Close a connection this shim is done with; how its close goes changes nothing here."""

    with contextlib.suppress(Exception):
        connection.close()


@dataclass
class _KeptConnection:
    """A real control-plane connection, what it was asked for with, and when and in which
    process it was opened."""

    connection: Any
    args: tuple[Any, ...]
    kwargs: dict[str, Any]
    opened_at: float
    pid: int


class _ControlConnections:
    """Each thread's control-plane connection, lent to the control-plane call running on it.

    One `threading.local` holds both halves: whether its thread is inside a control-plane call
    (`marked`), and the connection the thread keeps between them. A connection is taken out of
    it while a call has it and put back only when the harness's ``with`` block ends cleanly and
    leaves it idle, so nothing else can find it in use.
    """

    def __init__(self, connect: Callable[..., Any], *, clock: Callable[[], float],
                 report: Callable[[str], None], prove: Callable[[Any], bool], max_age: float,
                 getpid: Callable[[], int]) -> None:
        self._connect = connect
        self._clock = clock
        self._report = report
        self._prove = prove
        self._max_age = max_age
        self._getpid = getpid
        self._thread = threading.local()

    def marked(self, call: Callable[..., Any]) -> Callable[..., Any]:
        """`call`, with its thread marked as inside a control-plane call while it runs."""

        @functools.wraps(call)
        def in_control_plane(*args: Any, **kwargs: Any) -> Any:
            outer = getattr(self._thread, "calling", False)
            self._thread.calling = True
            try:
                return call(*args, **kwargs)
            finally:
                self._thread.calling = outer

        return in_control_plane

    def connect(self, *args: Any, **kwargs: Any) -> Any:
        """The harness's ``psycopg.connect``. Inside a control-plane call: a lent connection, the
        thread's kept one when it is fit, else a new one. Anywhere else: the retrying connect's
        own connection, which the harness's block closes as before."""

        if not getattr(self._thread, "calling", False):
            return self._connect(*args, **kwargs)
        kept = self._take_fit(args, kwargs)
        if kept is None:
            connection = self._connect(*args, **kwargs)
            # Each per-call connection ran its statements unprepared: none ran one five times,
            # psycopg's `prepare_threshold`. A kept one would start preparing the heartbeat's
            # INSERT on the server at the fifth; unprepared, every statement goes on the wire
            # exactly as before.
            connection.prepare_threshold = None
            kept = _KeptConnection(connection, args, dict(kwargs), self._clock(), self._getpid())
        return _LentConnection(self, kept)

    def _take_fit(self, args: tuple[Any, ...],
                  kwargs: dict[str, Any]) -> _KeptConnection | None:
        """The thread's kept connection when it may serve this call; otherwise None, the kept one
        dropped and journaled with why, in one word (`_unfit`), and nothing else."""

        kept = getattr(self._thread, "kept", None)
        self._thread.kept = None
        if kept is None:
            return None
        reason = self._unfit(kept, args, kwargs)
        if reason is None:
            return kept
        if reason != "inherited":
            _close_quietly(kept.connection)
        self._report(f"CONTROL_DB_CONNECTION_REPLACED:{reason}:"
                     f"{self._clock() - kept.opened_at:.1f}")
        return None

    def _unfit(self, kept: _KeptConnection, args: tuple[Any, ...],
               kwargs: dict[str, Any]) -> str | None:
        """Why `kept` may not serve a call that asks for `args` and `kwargs`, or None."""

        if kept.pid != self._getpid():
            # Opened by another process: a forked child holds a copy of the opener's socket, and
            # a statement or a close from here would land in the opener's session. It is dropped
            # untouched; psycopg closes a collected connection only in the process that opened it.
            return "inherited"
        if (kept.args, kept.kwargs) != (args, kwargs):
            # The App republished the lane's control DSN, and the agent now asks with that one.
            return "rotated"
        if self._clock() - kept.opened_at >= self._max_age:
            return "aged"
        if not _idle(kept.connection) or not self._proved(kept.connection):
            return "dead"
        return None

    def _proved(self, connection: Any) -> bool:
        try:
            return bool(self._prove(connection))
        except Exception:  # noqa: BLE001 - a proof that failed in any way proves nothing
            return False

    def give_back(self, kept: _KeptConnection, exc_type: type[BaseException] | None,
                  exc: BaseException | None, traceback: Any) -> None:
        """The end of the harness's ``with`` block. After a clean block an idle connection is kept
        for the thread's next control-plane call. Any other ends as psycopg's own exit ends it
        (rolled back after an error, committed otherwise, then closed), and is forgotten; an
        exception leaves the block unchanged."""

        connection = kept.connection
        if exc_type is None and _idle(connection) and getattr(self._thread, "kept", None) is None:
            self._thread.kept = kept
            return
        try:
            connection.__exit__(exc_type, exc, traceback)
        finally:
            _close_quietly(connection)


class _LentConnection:
    """What the harness's ``psycopg.connect`` returns inside a control-plane call.

    Its ``with`` block is handed the real psycopg connection (psycopg's own ``__enter__``), so
    everything the harness does with it inside is psycopg's; the end of the block gives it back
    (`_ControlConnections.give_back`). The harness uses the result of a control-plane connect
    only as that ``with``'s target.
    """

    def __init__(self, connections: _ControlConnections, kept: _KeptConnection) -> None:
        self._connections = connections
        self._kept = kept

    def __enter__(self) -> Any:
        return self._kept.connection.__enter__()

    def __exit__(self, exc_type: type[BaseException] | None, exc: BaseException | None,
                 traceback: Any) -> None:
        self._connections.give_back(self._kept, exc_type, exc, traceback)


def keep_control_plane_connections(harness: Any, *, clock: Callable[[], float] = time.monotonic,
                                   report: Callable[[str], None] = report_slow,
                                   prove: Callable[[Any], bool] = answers_in_time,
                                   max_age: float = CONTROL_CONNECTION_MAX_AGE_SECONDS,
                                   getpid: Callable[[], int] = os.getpid) -> None:
    """Keep each thread's control-plane connection open between the harness's calls.

    Inside one of `CONTROL_PLANE_CALLS` (its thread is marked for the call's length), the
    harness's ``psycopg.connect`` lends the thread's kept connection, proved first with one round
    trip (`prove`, `answers_in_time`), or opens one through the retrying connect when none is
    kept or the kept one is unfit: ``dead`` (not idle, or unproved), ``aged`` (older than
    `max_age`), ``rotated`` (asked for with another connection string: the App republished the
    control DSN) or ``inherited`` (opened by another process). Each replacement is one journal
    line, ``CONTROL_DB_CONNECTION_REPLACED:<why>:<its age in seconds>``. Every other connect is
    the retrying one, unchanged.

    The resident agent makes these calls through ``asyncio.to_thread``, on its event loop's
    default executor (``min(32, CPUs + 4)`` threads: 12 on the runners' 8 vCPUs), and more than
    one can run at once (a disposition beside a job's own event). A psycopg connection must never
    serve two threads at once, so each thread keeps its own: at most one per executor thread.
    `retry_control_plane_connects` must stand in for psycopg first: its connect opens them all.
    """

    stand_in = harness.psycopg
    if not isinstance(stand_in, _RetryingPsycopg):
        raise RuntimeError("the control plane's connects must be retried before they are kept")
    connections = _ControlConnections(stand_in.connect, clock=clock, report=report, prove=prove,
                                      max_age=max_age, getpid=getpid)
    stand_in.connect = connections.connect
    for name in CONTROL_PLANE_CALLS:
        setattr(harness, name, connections.marked(getattr(harness, name)))


# --- A login the server answers with an internal error, tried again (Google's alone) ------------

#: The fan-in's code for a login the server answered with SQLSTATE XX000 (internal_error): the
#: harness names a login's ErrorResponse ``postgres_error_`` and its SQLSTATE, lowercased.
INTERNAL_ERROR_LOGIN_CODE = "postgres_error_xx000"
#: How many characters of the server's message for such a login its journal line carries.
JOURNALED_MESSAGE_CHARACTERS = 200


def retry_internal_error_logins(fanin: Any) -> None:
    """Retry a login the server answers with an internal error (SQLSTATE XX000) as the harness
    retries one the pooler refused: in its slot, inside the harness's own budgets.

    The harness retries only a login the pooler or the front door refused or dropped
    (`RETRYABLE_CONNECT_CODES`: 08P01, 53300, 57P03, a connection lost before authentication, a
    failed connect), and on Google Cloud Lakebase's pooled endpoint now and then answers one login
    of a lane's 10,000 with XX000, which the harness counted as terminal: that one login failed
    the bout. It did twice in the edition's first sixteen or so full bouts, one login each time,
    both on 2026-11-11: 81 s after the bell, with the endpoint scaling up from 0.5 CU (bout 8,
    FINDINGS 69), and about 92 s after the bell in a fresh installation's first bout, with the
    endpoint awake since the arm's one wake, fixed at 2 CU and never resized or suspended
    (FINDINGS 79). Fixing the size did not prevent it. Ryan, 2026-11-11: "Retry it, both lanes".

    So this process's fan-in takes that one code into the set. The harness reads the set when a
    login fails, in a first login (`_open_client`) and in the reconnect of a held client the
    server reset (`_reconnect_client`), so both read this one. Each such retry is the harness's
    own: it pauses `CONNECT_RETRY_BACKOFF_SECONDS`, spends one of its slot's
    `MAX_RETRIES_PER_CLIENT` (3) and of its shard's `PARTITION_RETRY_BUDGET` (25), so of the
    lane's `MAX_RETRIES` (100), is recorded as a ``connect_retry`` diagnostic carrying the code
    and counted in the lane's ``retries``, and its time is the lane's. A reconnect answered XX000
    is tried again with the reconnect's own patience, each try a retry from the same budget. Both
    lanes' runners run this file, so the AlloyDB lane's logins are under the same rule. The card
    and the guide say so.

    What it does not do: it adds no budget and takes in no other code. A login that keeps getting
    XX000 past its slot's three tries, or once its shard's budget is spent, is terminal as before,
    under its own code (``postgres_error_xx000``). None of the four digests the arm seals
    (contract, config, generator, capacity model) reads the set, the harness's files stay as
    sealed, and AWS's and Azure's runners never load this file. Applied twice, it changes nothing.
    """

    fanin.RETRYABLE_CONNECT_CODES = frozenset(
        {*fanin.RETRYABLE_CONNECT_CODES, INTERNAL_ERROR_LOGIN_CODE})


def server_error_fields(body: bytes) -> dict[str, str]:
    """An ErrorResponse body's fields by their one-letter type: ``C`` is its SQLSTATE, ``M`` its
    message (the protocol's: each field a type byte and a NUL-terminated string)."""

    return {chr(field[0]): field[1:].decode("utf-8", errors="replace")
            for field in body.split(b"\0") if field}


def one_line(text: str, limit: int = JOURNALED_MESSAGE_CHARACTERS) -> str:
    """`text` as one journal field: each run of whitespace or unprintable characters one space,
    then its first `limit` characters."""

    return " ".join("".join(c if c.isprintable() else " " for c in text).split())[:limit]


def journal_internal_error_logins(fanin: Any, *,
                                  report: Callable[[str], None] = report_slow) -> None:
    """Journal each login the server answered with an internal error, in the server's own words.

    The harness keeps an ErrorResponse's SQLSTATE and nothing else, so no XX000's message had been
    seen (FINDINGS 79). Here a client's ErrorResponse, while the client is still logging in, is
    read as the harness reads it (`PostgresClient._handle_message`): an XX000's message is kept on
    that client, and the harness's own handling follows unchanged. When the harness records the
    failed login (`LaneRuntime.record_connection_diagnostic`: once per failed login, the failed
    client still in its slot on both paths), one line is journaled,
    ``FANIN_LOGIN_INTERNAL_ERROR:<lane>:<ordinal>:<stage>:<message>``. The stage is the harness's
    decision (``connect_retry`` retried in its slot, ``connect`` terminal, ``reconnect_retry`` or
    ``reconnect`` for a reset client's reconnect), and the message is its first 200 characters on
    one line. A journal that fails, in either half, changes nothing about the login.
    """

    client = fanin.PostgresClient
    handle_message = client._handle_message

    @functools.wraps(handle_message)
    def keep_internal_error_message(self: Any, kind: bytes, body: bytes) -> None:
        if kind == b"E" and not self.ready:
            with contextlib.suppress(Exception):
                fields = server_error_fields(body)
                if f"postgres_error_{fields.get('C', '').lower()}" == INTERNAL_ERROR_LOGIN_CODE:
                    self.internal_error_message = one_line(fields.get("M", ""))
        handle_message(self, kind, body)

    lane = fanin.LaneRuntime
    record = lane.record_connection_diagnostic

    @functools.wraps(record)
    def record_journaled(self: Any, *, ordinal: int, stage: str, code: str) -> None:
        if code == INTERNAL_ERROR_LOGIN_CODE:
            with contextlib.suppress(Exception):
                failed = self.clients[ordinal] if 0 <= ordinal < len(self.clients) else None
                message = getattr(failed, "internal_error_message", "")
                report(f"FANIN_LOGIN_INTERNAL_ERROR:{self.lane_id}:{ordinal}:{stage}:{message}")
        record(self, ordinal=ordinal, stage=stage, code=code)

    client._handle_message = keep_internal_error_message
    lane.record_connection_diagnostic = record_journaled


# --- A login that times out, tried again (Google's alone) ---------------------------------------

#: The fan-in's code for a login that timed out: the harness names a failed login's TimeoutError
#: ``connect_timeout`` (`_connect_failure_code`).
TIMED_OUT_LOGIN_CODE = "connect_timeout"


def retry_timed_out_logins(fanin: Any) -> None:
    """Retry a login that times out as the harness retries one the pooler refused: in its slot, on
    a new connection, inside the harness's own budgets.

    The harness gives a login `CONNECT_TIMEOUT_SECONDS` (20 s) from the moment its TCP connection
    is made (`_open_client` awaits the connect before the deadline starts) to its ReadyForQuery,
    and counts one still unfinished then as terminal on the first ("so does a login timeout, which
    is congestion a retry would only lengthen", at `RETRYABLE_CONNECT_CODES`). That holds on AWS.
    On Google Cloud the Lakebase lane's logins are slow now and then, on the kernel's
    retransmission rungs: the slowest percent took 3 to 10 s (FINDINGS 85 and 87) where the median
    takes about 70 ms (FINDINGS 89). On 2026-11-13 one login of a bout's 10,000 was still unfinished
    at 20 s, the first in about 75 full bouts: its shard had begun 700 logins and logged in 699,
    and that one failed the bout (FINDINGS 96). Ryan, 2026-11-13: "Retry it, both lanes".

    So this process's fan-in takes that one code into the set, beside XX000's. The harness names
    any TimeoutError of a failed login ``connect_timeout``: its own deadline's, and a TCP connect
    the kernel gave up on after its own retries (ETIMEDOUT, which Python raises as a TimeoutError;
    about two minutes at Linux's defaults), so both are retried. It reads the set when a login
    fails, in a first login (`_open_client`) and in the reconnect of a held client the server
    reset (`_reconnect_client`). Each such retry is the harness's own, as for a refusal: it closes
    the timed-out client, pauses `CONNECT_RETRY_BACKOFF_SECONDS`, spends one of its slot's
    `MAX_RETRIES_PER_CLIENT` (3) and of its shard's `PARTITION_RETRY_BUDGET` (25), so of the lane's
    `MAX_RETRIES` (100), is recorded as a ``connect_retry`` diagnostic carrying the code and
    counted in the lane's ``retries``, and logs in again from a new client on a new socket. Its
    time is the lane's: the slot's connect latency and the lane's clock count the 20 s and the
    retry. A reconnect that times out is tried again with the reconnect's own patience, each try a
    retry from the same budget, and a hold its reconnects never settle still ends at the hold's
    own limit (`HOLD_RESTART_LIMIT_SECONDS`). Both lanes' runners run this file, so the AlloyDB
    lane's logins are under the same rule. The card and the guide say so.

    What it does not do: it adds no budget, takes in no other code and moves no deadline. A login
    that keeps timing out past its slot's three tries, or once its shard's budget is spent, is
    terminal as before, under its own code (``connect_timeout``). None of the four digests the arm
    seals (contract, config, generator, capacity model) reads the set, the harness's files stay as
    sealed, and AWS's and Azure's runners never load this file. Applied twice, it changes nothing.
    """

    fanin.RETRYABLE_CONNECT_CODES = frozenset(
        {*fanin.RETRYABLE_CONNECT_CODES, TIMED_OUT_LOGIN_CODE})


def journal_timed_out_logins(fanin: Any, *,
                             report: Callable[[str], None] = report_slow) -> None:
    """Journal each login that timed out, and what the harness decided for it.

    The harness keeps a timed-out login's code alone, among the 16 diagnostics a lane carries
    (`CONNECTION_DIAGNOSTIC_LIMIT`) and, once one is terminal, in the lane's failure codes, so a
    retried one past the sixteenth would leave nothing but the lane's count. A timeout passes where
    XX000's journal reads a failed login: when the harness records it
    (`LaneRuntime.record_connection_diagnostic`: once per failed login, on both paths), one line is
    journaled, ``FANIN_LOGIN_TIMED_OUT:<lane>:<ordinal>:<stage>``. The stage is the harness's
    decision (``connect_retry`` retried in its slot, ``connect`` terminal, ``reconnect_retry`` or
    ``reconnect`` for a reset client's reconnect). It carries no message, as no server said one;
    the journal's own time says when. A journal that fails changes nothing about the login.
    """

    lane = fanin.LaneRuntime
    record = lane.record_connection_diagnostic

    @functools.wraps(record)
    def record_journaled(self: Any, *, ordinal: int, stage: str, code: str) -> None:
        if code == TIMED_OUT_LOGIN_CODE:
            with contextlib.suppress(Exception):
                report(f"FANIN_LOGIN_TIMED_OUT:{self.lane_id}:{ordinal}:{stage}")
        record(self, ordinal=ordinal, stage=stage, code=code)

    lane.record_connection_diagnostic = record_journaled


# --- The harness's wait for Lakebase at the bell, switched off (Google's alone) ------------------


def switch_off_the_lakebase_wake(harness: Any) -> None:
    """Switch off the harness's wait for Lakebase at the bell: here the App holds it awake.

    The harness makes a Lakebase lane released 30 s or more after its workers reported ready first
    have Lakebase answer one query on a new observer connection, after T0 and so on the lane's clock
    (`_wake_lane_database`, `LANE_DATABASE_WAKE_AFTER_DWELL_SECONDS`). A Lakebase compute suspends
    60 s after its last query and the lane's last one was at the arm: on 2026-12-04 an AWS bout rung
    150 s after its arm sent its first wave of logins to a compute that took longer than their 20 s
    to start. On Google Cloud that compute is not asleep at the bell. The arm wakes the endpoint and
    the App holds it awake, a ``SELECT 1`` on its direct host every 15 s, until the bout's cleanup
    lets it go or 30 minutes pass, well past an armed card's 180 s
    (`server/gcp_round5_pool.LakebaseWake`). Here the wait could only add a direct login to
    Lakebase's clock, which times only connections through the pooled host and the pool
    (docs/GCP.md).

    So this process's harness takes the step's threshold to infinity, and `_lane_database_to_wake`,
    which reads it from the harness's module each time a lane is released, never names a lane. That
    happens in this process: the resident agent releases its workers itself. The harness's files
    stay as sealed, the wait's other limits and its codes are untouched, and AWS's and Azure's
    runners never load this file. Applied twice, it changes nothing.
    """

    harness.LANE_DATABASE_WAKE_AFTER_DWELL_SECONDS = math.inf


def pooled_port() -> int | None:
    value = os.environ.get(POOLED_PORT_ENVIRONMENT, "")
    return int(value) if value.isdigit() and 1 <= int(value) <= 65535 else None


def project_id() -> str | None:
    value = os.environ.get(PROJECT_ENVIRONMENT, "")
    return value if PROJECT_ID.fullmatch(value) else None


def raise_open_files(limit: int = OPEN_FILES) -> int:
    """Raise the soft open-file limit to `limit`, within the hard one; never lower it."""

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    target = limit if hard == resource.RLIM_INFINITY else min(limit, hard)
    if soft != resource.RLIM_INFINITY and soft < target:
        resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
    return resource.getrlimit(resource.RLIMIT_NOFILE)[0]


def gcp_runner_sha256(root: Path | None = None) -> str:
    digest = hashlib.sha256()
    for name in GCP_RUNNER_ASSETS:
        digest.update(name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(((root or Path(_RUNNER_DIRECTORY)) / name).read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


def gcp_attestation_path(lane_id: str) -> Path:
    if _LANE_ID.fullmatch(lane_id) is None:
        raise ValueError("not a lane ID")
    return ATTESTATION_DIRECTORY / f"lakebase-anti-demo-round5-{lane_id}.gcp-attestation.json"


def attest(lane_id: str) -> None:
    """Record this process and the Google files it loaded, before the harness attests its own."""

    path = gcp_attestation_path(lane_id)
    temporary = path.with_suffix(f".tmp-{os.getpid()}")
    temporary.write_text(json.dumps({"pid": os.getpid(), "gcp_runner_sha256": gcp_runner_sha256()},
                                    sort_keys=True, separators=(",", ":")), encoding="utf-8")
    temporary.chmod(0o600)
    temporary.replace(path)


# --- The two boto3 clients, on Google ------------------------------------------------------------


def secret_identifier(region: str, name: str) -> str:
    """The ARN-shaped identifier the harness is handed for Secret Manager secret `name`."""

    identifier = f"arn:aws:secretsmanager:{region}:000000000000:secret:{name}"
    if SECRET_ID.fullmatch(identifier) is None:
        raise ValueError("not a Secret Manager secret ID, or not a region")
    return identifier


def queue_address(project: str, subscription: str) -> str:
    """The address the resident agent is handed as its queue URL."""

    address = f"pubsub://{project}/{subscription}"
    if QUEUE_ADDRESS.fullmatch(address) is None:
        raise ValueError("not a project and subscription")
    return address


class ResourceNotFoundException(Exception):  # noqa: N818 - Secrets Manager's own name
    """A secret with no version yet, which the harness waits out (the installer writes it)."""


class SecretManagerSecrets:
    """Secrets Manager's ``GetSecretValue``, as the harness calls it, on Secret Manager.

    A secret the VM's account may not read yet (403) is waited out like one not written yet: its
    binding is made by the same apply that makes the VM and reaches Secret Manager a little later.
    It is noted once on stderr (the journal); the install's transport proof catches a runner that
    never gets the role.
    """

    def __init__(self, project: str, credential: Any, *,
                 read: Callable[..., str | None] = secret_manager_secret,
                 master_secret: str | None = None, master_login: str | None = None) -> None:
        self._project = project
        self._credential = credential
        self._read = read
        self._refusal_noted = False
        self._master_secret = master_secret if master_secret is None else master_secret.strip()
        self._master_login = (master_login or "postgres").strip() or "postgres"
        self.exceptions = types.SimpleNamespace(ResourceNotFoundException=ResourceNotFoundException)

    def get_secret_value(self, *, SecretId: str, VersionStage: str = "AWSCURRENT",  # noqa: N803
                         **_ignored: Any) -> dict[str, str]:
        match = SECRET_ID.fullmatch(SecretId)
        if match is None or VersionStage != "AWSCURRENT":
            raise ValueError("not a Secret Manager secret identifier this runner was given")
        try:
            value = self._read(self._project, match.group("name"), self._credential)
        except urllib.error.HTTPError as error:
            if error.code != 403:
                raise
            if not self._refusal_noted:
                self._refusal_noted = True
                print("SECRET_MANAGER_REFUSED_WAITING: the VM's account may not read the secret "
                      "yet", file=sys.stderr, flush=True)
            raise ResourceNotFoundException(match.group("name")) from None
        if not value:
            raise ResourceNotFoundException(match.group("name"))
        if self._master_secret and match.group("name") == self._master_secret:
            return {"SecretString": master_credential_json(value, self._master_login)}
        return {"SecretString": value}


def master_credential_json(value: str, login: str) -> str:
    """The competitor's master credential as the harness reads it: JSON with ``username`` and
    ``password``. A bare password (Terraform's secret) is wrapped with `login`; a JSON credential
    is handed over as it is."""

    try:
        parsed = json.loads(value)
    except ValueError:
        parsed = None
    if isinstance(parsed, dict) and "username" in parsed and "password" in parsed:
        return value
    return json.dumps({"username": login, "password": value}, sort_keys=True,
                      separators=(",", ":"))


class PubSubSqs:
    """SQS's ``ReceiveMessage`` and ``DeleteMessage``, as the resident agent calls them.

    One message at a time, as the agent asks. Its receipt handle names the message held here
    until the agent deletes it, which acknowledges it on Pub/Sub. A message still held at the next
    receive is one the agent left (it could not finish the event): it is handed back with the
    visibility timeout it was received under, and comes back once that passes.
    """

    def __init__(self, credential: Any, *,
                 queue_factory: Callable[[str, str, Any], Any] = pumped_control_queue) -> None:
        self._credential = credential
        self._factory = queue_factory
        self._queues: dict[str, Any] = {}
        self._held: dict[str, tuple[str, ControlMessage, float]] = {}

    def _queue(self, address: str) -> Any:
        if address not in self._queues:
            match = QUEUE_ADDRESS.fullmatch(address)
            if match is None:
                raise ValueError("not a Pub/Sub queue address")
            self._queues[address] = self._factory(match.group("project"),
                                                  match.group("subscription"), self._credential)
        return self._queues[address]

    def receive_message(self, *, QueueUrl: str, MaxNumberOfMessages: int = 1,  # noqa: N803
                        WaitTimeSeconds: int = 1,  # noqa: N803
                        VisibilityTimeout: int = VISIBILITY_TIMEOUT_SECONDS,  # noqa: N803
                        **_ignored: Any) -> dict[str, Any]:
        if MaxNumberOfMessages != 1:
            raise ValueError("the resident agent takes one control message at a time")
        queue = self._queue(QueueUrl)
        for handle in [handle for handle, (address, _, _) in self._held.items()
                       if address == QueueUrl]:
            _address, left, visibility_timeout = self._held.pop(handle)
            left.leave(visibility_timeout)
        received = queue.receive(float(max(WaitTimeSeconds, 1)))
        messages = []
        for message in received:
            handle = secrets.token_hex(16)
            self._held[handle] = (QueueUrl, message, float(VisibilityTimeout))
            messages.append({"Body": message.body, "ReceiptHandle": handle})
        return {"Messages": messages} if messages else {}

    def delete_message(self, *, QueueUrl: str, ReceiptHandle: str, **_ignored: Any) -> dict:  # noqa: N803
        held = self._held.get(ReceiptHandle)
        if held is None or held[0] != QueueUrl:
            raise ValueError("unknown receipt handle")
        del self._held[ReceiptHandle]
        held[1].acknowledge()
        return {}


class GcpClients:
    """The two boto3 clients the harness makes, and nothing else of boto3."""

    def __init__(self, project: str, credential: Any, *, master_secret: str | None = None,
                 master_login: str | None = None) -> None:
        self._made = {"sqs": lambda: PubSubSqs(credential),
                      "secretsmanager": lambda: SecretManagerSecrets(
                          project, credential, master_secret=master_secret,
                          master_login=master_login)}

    def client(self, service_name: str, *_args: Any, **_kwargs: Any) -> Any:
        if service_name not in self._made:
            raise RuntimeError(f"the GCP runner has no {service_name}: nothing here calls AWS")
        return self._made[service_name]()


def install(project: str, credential: Any) -> None:
    """Register the stand-in ``boto3`` and ``botocore.config`` before the harness is imported."""

    clients = GcpClients(project, credential,
                         master_secret=os.environ.get(MASTER_SECRET_ENVIRONMENT) or None,
                         master_login=os.environ.get(MASTER_LOGIN_ENVIRONMENT) or None)
    boto3 = types.ModuleType("boto3")
    boto3.client = clients.client  # type: ignore[attr-defined]
    boto3.Session = lambda **_kwargs: types.SimpleNamespace(client=clients.client)  # type: ignore[attr-defined]
    botocore = types.ModuleType("botocore")
    config = types.ModuleType("botocore.config")
    config.Config = lambda **kwargs: types.SimpleNamespace(**kwargs)  # type: ignore[attr-defined]
    botocore.config = config  # type: ignore[attr-defined]
    sys.modules.update({"boto3": boto3, "botocore": botocore, "botocore.config": config})


# --- The watcher: requests from metadata, answers in guest attributes ----------------------------


def _boot_id() -> str:
    try:
        return Path("/proc/sys/kernel/random/boot_id").read_text(encoding="utf-8").strip()
    except OSError:
        return "unknown"


def gate(spec: dict[str, Any], credential: Any, *,
         read: Callable[..., str | None] = secret_manager_secret,
         connect: Callable[..., Any] | None = None) -> dict[str, Any]:
    """One exact transaction through the pool on the private address, with `sslmode=require`.

    `spec` names the host, port, database, project, the Secret Manager secret holding the
    cluster's admin password (bare, as Terraform wrote it, or JSON with ``username`` and
    ``password``) and the admin login. The answer says whether the pooled port committed,
    refused, or failed otherwise, and names no credential.
    """

    if connect is None:
        import psycopg

        connect = psycopg.connect
    raw = read(str(spec["project"]), str(spec["secret_id"]), credential)
    if not raw:
        return {"committed": False, "refused": False, "error": "secret_unavailable"}
    master = json.loads(master_credential_json(raw, str(spec.get("username") or "postgres")))
    try:
        connection = connect(
            host=str(spec["host"]), port=int(spec["port"]), dbname=str(spec["dbname"]),
            user=str(master["username"]), password=str(master["password"]), sslmode="require",
            connect_timeout=GATE_CONNECT_TIMEOUT_SECONDS, autocommit=True,
            application_name="lakebase-anti-demo-round-5")
    except Exception as error:  # noqa: BLE001 - every refusal is one answer
        name = type(error).__name__
        return {"committed": False, "refused": name == "OperationalError", "error": name}
    try:
        with connection.transaction():
            connection.execute("select 1")
        return {"committed": True, "refused": False, "error": ""}
    except Exception as error:  # noqa: BLE001
        return {"committed": False, "refused": False, "error": type(error).__name__}
    finally:
        connection.close()


def clear_replies(*, keep: Iterable[str] = WATCHER_KEYS,
                  keys: Callable[[], list[str]] = guest_attribute_keys,
                  delete: Callable[[str], None] = delete_guest_attribute,
                  metadata: MetadataCalls | None = None) -> None:
    """Drop up to one maximum reply per turn, keeping the namespace bounded. An old install
    could leave 96 chunks: deleting them all at ten calls a minute would strand a new request.
    The watcher attestation and anything this channel could not have written stay."""

    calls = metadata or MetadataCalls()
    kept = frozenset(keep)
    stale = [key for key in calls.send(keys) if key not in kept and GUEST_KEY.fullmatch(key)]
    for key in stale[:REPLY_MAX_CHUNKS + 3]:  # chunks, count, stderr, status
        calls.send(delete, key)


def handle_request(request: dict[str, Any], credential: Any, *,
                   run: Callable[..., Any] = subprocess.run) -> tuple[int, str, str]:
    """One request's status, stdout and stderr."""

    kind = str(request.get("kind") or "")
    payload = request.get("payload")
    if kind == "ping":
        return 0, "pong", ""
    if kind == "gate":
        spec = json.loads(payload) if isinstance(payload, str) else dict(payload or {})
        return 0, json.dumps(gate(spec, credential), sort_keys=True), ""
    if kind == "harness":
        if not isinstance(payload, str) or re.fullmatch(r"[A-Za-z0-9+/=_-]{1,60000}",
                                                         payload) is None:
            return 65, "", "RUNNER_ERROR:request_invalid"
        try:
            completed = run([str(RUN_SCRIPT), payload], capture_output=True, text=True,
                            timeout=REQUEST_BOUND_SECONDS, check=False)
        except subprocess.TimeoutExpired:
            return 124, "", "RUNNER_ERROR:request_timed_out"
        return int(completed.returncode), str(completed.stdout), str(completed.stderr)
    return 65, "", f"RUNNER_ERROR:request_kind_unknown:{kind[:32]}"


def last_request_id(path: Path | None = None) -> str | None:
    """The last request this VM's watcher took (`remember_request_id`), or None: none yet, or a
    file that holds no request ID. `path` is `LAST_REQUEST_PATH` unless given."""

    try:
        value = (path or LAST_REQUEST_PATH).read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return None
    return value if REQUEST_ID.fullmatch(value) else None


def remember_request_id(request_id: str, path: Path | None = None, *,
                        report: Callable[[str], None] = report_slow) -> None:
    """Keep `request_id` as the last request taken, replaced whole as `attest` replaces its file.
    Never run a command whose marker a restarted watcher could not read back."""

    path = path or LAST_REQUEST_PATH
    temporary = path.with_name(f"{path.name}.tmp-{os.getpid()}")
    try:
        temporary.write_text(request_id + "\n", encoding="utf-8")
        temporary.chmod(0o600)
        temporary.replace(path)
    except OSError as error:
        report(f"WATCHER_LAST_REQUEST_UNSAVED:{type(error).__name__}")
        raise


def _request_of(value: str | None) -> tuple[str, dict[str, Any]] | None:
    """The request a metadata value holds, and its ID; None when it holds none to run."""

    if value is None:
        return None
    try:
        request = json.loads(value)
    except ValueError:
        return None
    if not isinstance(request, dict):
        return None
    request_id = str(request.get("id") or "")
    return (request_id, request) if REQUEST_ID.fullmatch(request_id) else None


def watch(*, credential: Any | None = None, once: bool = False,
          attribute: Callable[..., tuple[str | None, str | None]] = instance_attribute,
          write: Callable[[str, str], None] = write_guest_attribute,
          clear: Callable[[], None] | None = None,
          run: Callable[..., Any] = subprocess.run,
          sleep: Callable[[float], None] = time.sleep,
          clock: Callable[[], float] = time.monotonic,
          last_request: Path | None = None) -> int:
    """Read requests from instance metadata and answer each once, in guest attributes.

    The metadata server's ``wait_for_change`` without an ETag waits for the *next* change, so a
    request already there (written before this watcher started, or while the key was absent)
    would wait out the whole 60 s. With no ETag in hand the watcher therefore reads plainly, runs
    what it finds if it is new, and from then on waits naming the ETag of what it has seen.

    A request is taken at most once, as SSM runs a command once: its ID is kept on disk
    (`LAST_REQUEST_PATH`) before it runs, and read back at start, so a watcher restarted under a
    request, or after it, never runs it again. The in-memory check stands beside it.
    """

    credential = MetadataCredential() if credential is None else credential
    metadata = MetadataCalls(clock=clock, sleep=sleep)
    # One segment each (`gcp_io.flat_key`): run 9 (2026-11-10) wrote `watcher/ready`, which the
    # metadata server refused with 400, and this unit crash-looped on it.
    metadata.send(write, WATCHER_READY_KEY, f"{_boot_id()}:{os.getpid()}")
    metadata.send(write, WATCHER_GCP_KEY, gcp_runner_sha256())
    last_id = last_request_id(last_request)
    etag: str | None = None
    while True:
        value, etag = metadata.send(
            attribute, REQUEST_KEY, guest=False, wait_for_change=etag is not None,
            last_etag=etag, timeout_seconds=WATCH_TIMEOUT_SECONDS)
        taken = _request_of(value)
        if taken is not None and taken[0] != last_id:
            request_id, request = taken
            # The App serializes requests per VM and checks the ID in this single
            # reply. Older Apps still expect per-request keys and a final status.
            compact_gate = (request.get("kind") == "gate"
                            and request.get("reply_key") == GATE_REPLY_KEY)
            # Cleanup is safe to resume after a restart; it must not consume this ID. From
            # the marker onward, only the individual writes of the answer may be retried.
            if not compact_gate:
                if clear is None:
                    clear_replies(metadata=metadata)
                else:
                    metadata.send(clear)
            remember_request_id(request_id, last_request)
            last_id = request_id
            status, stdout, stderr = handle_request(request, credential, run=run)
            if compact_gate and status == 0 and not stderr:
                metadata.send(write, GATE_REPLY_KEY, f"{request_id}:{stdout}")
            else:
                publish_reply(request_id, status, stdout, stderr, write=write, metadata=metadata)
            if once:
                return 0
        if etag is None:
            sleep(UNWATCHED_READ_SECONDS)


def _configure_fanin(harness: Any | None) -> None:
    """The parent and every spawned worker must use the same login and reporting rules."""
    import round5_fanin

    require_tls_for(harness, round5_fanin, require_tls_hosts())
    journal_held_client_losses(round5_fanin)
    retry_internal_error_logins(round5_fanin)
    journal_internal_error_logins(round5_fanin)
    retry_timed_out_logins(round5_fanin)
    journal_timed_out_logins(round5_fanin)


def main() -> int:
    if len(sys.argv) >= 2 and sys.argv[1] == "--watch":
        return watch(once="--once" in sys.argv[2:])
    if len(sys.argv) == 6 and sys.argv[1] == "--publish-reply":
        _, _, reply_id, status, out_path, err_path = sys.argv
        publish_reply(reply_id, int(status), Path(out_path).read_text(encoding="utf-8"),
                      Path(err_path).read_text(encoding="utf-8"))
        return 0
    project = project_id()
    if project is None:
        print(f"{PROJECT_ENVIRONMENT} must be the installation's project", file=sys.stderr)
        return 2
    port = pooled_port()
    if port is None:
        print(f"{POOLED_PORT_ENVIRONMENT} must be the competitor's pooled port", file=sys.stderr)
        return 2
    raise_open_files()
    if len(sys.argv) == 6 and sys.argv[1] == "--resident-agent":
        attest(sys.argv[2])
    install(project, MetadataCredential())
    import connection_spike_runner

    # Before the harness runs anything: its fan-in reads the client port through this, in this
    # process. Its workers are handed their addresses, so they need no such step.
    point_bouts_at_the_pooler(connection_spike_runner, port)
    time_the_control_plane(connection_spike_runner)
    retry_control_plane_connects(connection_spike_runner)
    keep_control_plane_connections(connection_spike_runner)
    switch_off_the_lakebase_wake(connection_spike_runner)
    _configure_fanin(connection_spike_runner)
    return connection_spike_runner.main()


if __name__ == "__main__":
    raise SystemExit(main())
if __name__ == "__mp_main__":
    # A fan-in worker, before it imports the harness. Its parent passed main()'s check on the same
    # environment, and a worker reads no secret: what it must not do is find a boto3 of its own,
    # and its clients to the competitor's addresses take the same TLS mode as the parent's. The
    # workers make the bout's logins, so a login answered with an internal error, or one that times
    # out, is retried, and journaled, here above all. A worker makes no control-plane call, so
    # nothing here keeps a connection, and a spawned interpreter holds none of its parent's (nor
    # would a forked one use it: `_ControlConnections._unfit`).
    install(os.environ.get(PROJECT_ENVIRONMENT, ""), MetadataCredential())
    _configure_fanin(None)
